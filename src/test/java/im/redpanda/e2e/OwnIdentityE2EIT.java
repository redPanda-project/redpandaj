package im.redpanda.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.gson.JsonParser;
import im.redpanda.testutil.TestNodeProcess;
import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Stream;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The protocol 24 switch on a running node: only with it, the identity anchor file appears. */
@Tag("pr")
class OwnIdentityE2EIT {

  private static final String SWITCH = "redpanda.protocol24";

  @TempDir Path workDir;

  @Test
  void onlyTheSwitchAddsTheIdentityFileAndTheSettingsKeepTheirShape() throws Exception {
    Path off = Files.createDirectory(workDir.resolve("off"));
    Path on = Files.createDirectory(workDir.resolve("on"));
    int offPort = freePort();
    int onPort = freePort();

    run(off, offPort, false);
    run(on, onPort, true);

    Set<String> without = files(off, offPort);
    Set<String> with = files(on, onPort);
    assertThat(with).contains("identityAnchor.json");
    with.remove("identityAnchor.json");
    assertThat(with).isEqualTo(without);
    assertThat(without).noneMatch(name -> name.startsWith("identityAnchor"));
    assertThat(settingsMembers(on, onPort)).isEqualTo(settingsMembers(off, offPort));
  }

  private static void run(Path directory, int port, boolean protocol24) throws Exception {
    String before = System.getProperty(SWITCH);
    System.setProperty(SWITCH, Boolean.toString(protocol24));
    try (TestNodeProcess node = TestNodeProcess.start(directory, port, "", 0)) {
      assertThat(node.awaitReady(Duration.ofSeconds(60))).as(node.getCombinedOutput()).isTrue();
      if (protocol24) {
        long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
        while (!node.getCombinedOutput().contains("new key bundle:")) {
          assertThat(System.nanoTime()).as(node.getCombinedOutput()).isLessThan(deadline);
          Thread.sleep(100);
        }
      }
      node.stop(Duration.ofSeconds(30));
    } finally {
      if (before == null) {
        System.clearProperty(SWITCH);
      } else {
        System.setProperty(SWITCH, before);
      }
    }
  }

  /** The names in the data directory, without the port that tells the two nodes apart. */
  private static Set<String> files(Path directory, int port) throws IOException {
    try (Stream<Path> files = Files.list(directory.resolve("data"))) {
      return new TreeSet<>(
          files.map(f -> f.getFileName().toString().replace(Integer.toString(port), "")).toList());
    }
  }

  private static Set<String> settingsMembers(Path directory, int port) throws IOException {
    Path file = directory.resolve("data").resolve("localSettings" + port + ".json");
    return JsonParser.parseString(Files.readString(file)).getAsJsonObject().keySet();
  }

  private static int freePort() throws IOException {
    try (ServerSocket socket = new ServerSocket(0)) {
      return socket.getLocalPort();
    }
  }
}
