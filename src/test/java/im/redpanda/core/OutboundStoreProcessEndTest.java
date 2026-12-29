package im.redpanda.core;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.ByteString;
import im.redpanda.mailbox.OhId;
import im.redpanda.mailbox.OutboundHandleStore.HandleRecord;
import im.redpanda.mailbox.OutboundStore;
import im.redpanda.outbound.v1.MailItem;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * T237: every operation is committed when it returns, so it has to survive a process which ends
 * without {@code close()} of the outbound store (a kill, or a shutdown that hangs).
 */
class OutboundStoreProcessEndTest {

  private static final int PORT = 59725;

  @TempDir Path workDir;

  @Test
  void committedEntriesSurviveAProcessEndWithoutClose() throws Exception {
    run("write");

    run("read");
  }

  private void run(String mode) throws Exception {
    Path log = workDir.resolve(mode + ".log");
    Process process =
        new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp",
                System.getProperty("java.class.path"),
                Child.class.getName(),
                mode)
            .directory(workDir.toFile())
            .redirectErrorStream(true)
            .redirectOutput(log.toFile())
            .start();
    if (!process.waitFor(60, TimeUnit.SECONDS)) {
      process.destroyForcibly().waitFor();
    }
    assertThat(process.exitValue()).as(Files.readString(log)).isZero();
  }

  /** Writes a handle with one item and ends by {@code halt}, or looks for both. */
  public static final class Child {
    public static void main(String[] args) {
      ServerContext serverContext = new ServerContext();
      serverContext.setPort(PORT);
      OutboundStore store = OutboundStore.forContext(serverContext);
      byte[] id = new byte[OhId.GARLIC_BYTES];
      id[0] = 7;
      OhId ohId = OhId.fromBytes(id);
      if (args[0].equals("write")) {
        store.handles().put(ohId, new HandleRecord(new byte[32], 1L, Long.MAX_VALUE));
        store
            .mailbox()
            .addMessage(
                ohId, MailItem.newBuilder().setPayload(ByteString.copyFromUtf8("kept")).build());
        Runtime.getRuntime().halt(0);
      }
      boolean found =
          store.handles().get(ohId) != null && store.mailbox().fetchMessages(ohId, 10).size() == 1;
      Runtime.getRuntime().halt(found ? 0 : 1);
    }
  }
}
