package im.redpanda.mailbox;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.ServerContext;
import im.redpanda.mailbox.OutboundHandleStore.HandleRecord;
import im.redpanda.mailbox.OutboundHandleStore.PutOutcome;
import im.redpanda.ops.JobScheduler;
import im.redpanda.ops.Log;
import io.sentry.NoOpTransportFactory;
import io.sentry.Sentry;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The store is opened while the node starts, before {@code Log.init} has run, and reports a damaged
 * file from there. A child JVM, so that {@code Log.init} has certainly never run.
 */
class OutboundStoreBeforeLogInitTest {

  private static final int PORT = 59726;

  @TempDir Path workDir;

  @Test
  void aDamagedFileIsSetAsideWithSentryOnBeforeLogInit() throws Exception {
    Path data = Files.createDirectories(workDir.resolve("data"));
    Path file = data.resolve("outbound_v2_" + PORT + ".mapdb");
    byte[] damaged = "not a database".getBytes(StandardCharsets.UTF_8);
    Files.write(file, damaged);
    Path log = workDir.resolve("child.log");

    Process process =
        new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp",
                System.getProperty("java.class.path"),
                Child.class.getName())
            .directory(workDir.toFile())
            .redirectErrorStream(true)
            .redirectOutput(log.toFile())
            .start();
    if (!process.waitFor(60, TimeUnit.SECONDS)) {
      process.destroyForcibly().waitFor();
    }

    assertThat(process.exitValue()).as(Files.readString(log)).isZero();
    try (Stream<Path> files = Files.list(data)) {
      List<Path> backups =
          files.filter(p -> p.getFileName().toString().contains(".damaged-")).toList();
      assertThat(backups).hasSize(1);
      assertThat(Files.readAllBytes(backups.get(0))).isEqualTo(damaged);
    }
  }

  /**
   * Opens the store as the node does, with Sentry on. A {@code beforeSend} hook counts the events
   * and drops them, so nothing leaves the JVM.
   */
  public static final class Child {
    public static void main(String[] args) {
      try {
        run();
        Runtime.getRuntime().halt(0);
      } catch (Throwable e) {
        e.printStackTrace();
        Runtime.getRuntime().halt(1);
      }
    }

    private static void run() throws Exception {
      List<Object> reported = new CopyOnWriteArrayList<>();
      Sentry.init(
          options -> {
            options.setDsn("https://public@sentry.invalid/1");
            options.setTransportFactory(NoOpTransportFactory.getInstance());
            options.setSendClientReports(false);
            options.setBeforeSend(
                (event, hint) -> {
                  reported.add(event);
                  return null;
                });
          });
      Log.sentryAllowed = true;
      ServerContext serverContext = new ServerContext();
      serverContext.setPort(PORT);

      OutboundStore store = OutboundStore.forContext(serverContext);

      PutOutcome outcome =
          store
              .handles()
              .putWithinCap(
                  OhId.fromHex("aa".repeat(OhId.GARLIC_BYTES)),
                  new HandleRecord(new byte[32], 1L, Long.MAX_VALUE),
                  10);
      assertThat(outcome).isEqualTo(PutOutcome.CREATED);
      assertThat(reported).as("the damaged file is reported").hasSize(1);
      // the throttle holds before Log.init too: ten reports in all
      for (int i = 0; i < 20; i++) {
        Log.sentry("report " + i);
      }
      assertThat(reported).hasSize(10);

      // the first slot is freed after a period, not by the start of the job
      Log.init(serverContext);
      finishStartedJobs();
      Log.sentry("one more");
      assertThat(reported).hasSize(10);
    }

    /** Waits for what the jobs run at once; their later runs are cancelled. */
    private static void finishStartedJobs() throws Exception {
      Field field = JobScheduler.class.getDeclaredField("jobScheduler");
      field.setAccessible(true);
      JobScheduler scheduler = (JobScheduler) field.get(null);
      scheduler.shutdown();
      assertThat(scheduler.awaitTermination(30, TimeUnit.SECONDS)).isTrue();
    }
  }
}
