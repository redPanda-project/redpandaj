package im.redpanda.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.gson.JsonParser;
import im.redpanda.crypto.policy.TestRoots;
import im.redpanda.testutil.TestNodeLauncher;
import im.redpanda.testutil.TestNodeProcess;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.jar.Attributes;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;
import java.util.jar.Manifest;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Update format v2 between real nodes. A node with a test update root hands out a jar signed with
 * the operator's tool, a second node with that root installs it and restarts, and a node without
 * that root stays connected and gets nothing. TEST ROOTS AND TEST KEYS ONLY.
 */
public class UpdateV2E2EIT {

  /**
   * The test root of the two nodes. It is not the testnet one, so that the third node ignores the
   * offers also in a build with that root embedded.
   */
  private static final TestRoots.TestRoot ROOT = TestRoots.PRODUCTION;

  private static final String UPDATE_ROOT =
      "-D" + TestNodeLauncher.UPDATE_ROOT_PROPERTY + "=production";

  private static final Duration READY = Duration.ofSeconds(60);

  @TempDir Path temp;

  @Test
  void aSignedJarIsInstalledByANodeWithTheRootAndLeavesTheOthersAlone() throws Exception {
    byte[] release = jar("the release");
    Path dirA = node("a", release, Duration.ofMinutes(5));
    Path dirB = node("b", jar("what b runs"), Duration.ofHours(1));
    byte[] runByC = jar("what c runs");
    Path dirC = node("c", runByC, Duration.ofHours(1));
    int portA = freePort();

    // the first start of a node writes its settings, which the tool then signs into
    try (TestNodeProcess first = TestNodeProcess.start(dirA, portA, "", 0, UPDATE_ROOT)) {
      assertThat(first.awaitReady(READY)).as(first.getCombinedOutput()).isTrue();
      first.stop(Duration.ofSeconds(10));
    }
    sign(dirA, portA);
    String record = member(dirA, portA, "updateV2");
    assertThat(record).isNotNull();

    String seed = "127.0.0.1:" + portA;
    try (TestNodeProcess a = TestNodeProcess.start(dirA, portA, "", 0, UPDATE_ROOT)) {
      assertThat(a.awaitReady(READY)).as(a.getCombinedOutput()).isTrue();
      String idOfA = first(a.getStdout(), "NODE_READY port=\\d+ kad=(\\S+)");

      try (TestNodeProcess c = TestNodeProcess.start(dirC, freePort(), seed, 1)) {
        assertThat(c.awaitReady(READY)).as(c.getCombinedOutput()).isTrue();
        String connection = connectionTo(c, idOfA);

        int portB = freePort();
        try (TestNodeProcess b = TestNodeProcess.start(dirB, portB, seed, 1, UPDATE_ROOT)) {
          assertThat(b.awaitExit(Duration.ofSeconds(90)))
              .as("b restarts after the install\n%s", b.getCombinedOutput())
              .isTrue();
          assertThat(b.exitCode()).isZero();
          assertThat(b.getStdout()).contains("NODE_JAR update verified and installed");
          assertThat(dirB.resolve("update")).hasBinaryContent(release);
          assertThat(member(dirB, portB, "updateV2")).isEqualTo(record);
          assertNoDesync(b);
        }

        // time for anything that would still reach c, or break its connection
        TimeUnit.SECONDS.sleep(5);
        assertThat(connectionTo(c, idOfA)).as("the same connection").isEqualTo(connection);
        c.stop(Duration.ofSeconds(10));
        assertThat(dirC.resolve("update")).doesNotExist();
        assertThat(dirC.resolve("redpanda.jar")).hasBinaryContent(runByC);
        assertNoDesync(c);
      }
      a.stop(Duration.ofSeconds(10));
      assertNoDesync(a);
    }
  }

  private static void assertNoDesync(TestNodeProcess node) {
    assertThat(node.getCombinedOutput()).doesNotContain("unknown command", "protocol desync");
  }

  /** The identity of the connection of {@code node} to the peer {@code id}, once there is one. */
  private static String connectionTo(TestNodeProcess node, String id) throws Exception {
    Pattern pattern = Pattern.compile("NODE_PEERS.* " + Pattern.quote(id) + "@(\\d+)");
    Instant deadline = Instant.now().plus(READY);
    while (Instant.now().isBefore(deadline)) {
      int seen = node.getStdout().length();
      node.send("peers");
      TimeUnit.MILLISECONDS.sleep(500);
      Matcher matcher = pattern.matcher(node.getStdout().substring(seen));
      if (matcher.find()) {
        return matcher.group(1);
      }
    }
    throw new AssertionError("no connection to " + id + "\n" + node.getCombinedOutput());
  }

  private static String first(String text, String regex) {
    Matcher matcher = Pattern.compile(regex).matcher(text);
    assertThat(matcher.find()).as(text).isTrue();
    return matcher.group(1);
  }

  /** A node directory with the jar the node runs, {@code age} old. */
  private Path node(String name, byte[] jar, Duration age) throws IOException {
    Path directory = Files.createDirectory(temp.resolve(name));
    Path file = Files.write(directory.resolve("redpanda.jar"), jar);
    Files.setLastModifiedTime(file, FileTime.from(Instant.now().minus(age)));
    return directory;
  }

  private static byte[] jar(String content) throws IOException {
    Manifest manifest = new Manifest();
    manifest.getMainAttributes().put(Attributes.Name.MANIFEST_VERSION, "1.0");
    manifest.getMainAttributes().put(Attributes.Name.MAIN_CLASS, "im.redpanda.App");
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (JarOutputStream out = new JarOutputStream(bytes, manifest)) {
      out.putNextEntry(new JarEntry("content"));
      out.write(content.getBytes(StandardCharsets.UTF_8));
      // the tool signs a jar only with its dependencies
      out.putNextEntry(new JarEntry("org/apache/logging/log4j/LogManager.class"));
    }
    return bytes.toByteArray();
  }

  /** Runs {@code UpdateTool sign} in the directory of the stopped node. */
  private void sign(Path directory, int port) throws Exception {
    Path keys =
        Files.writeString(
            temp.resolve("keys.json"),
            "{\"format\":\"redpanda-root-keys\",\"version\":1,\"rootProfile\":"
                + ROOT.profileId()
                + ",\"privateKeys\":["
                + quoted(ROOT.privateKeys().values().stream().map(k -> k.bytes()).toList())
                + "],\"publicKeys\":["
                + quoted(ROOT.encodedPublicKeys())
                + "]}");
    Path log = temp.resolve("tool.log");
    Process tool =
        new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp",
                System.getProperty("java.class.path"),
                "im.redpanda.updater.UpdateTool",
                "sign",
                "--artifact",
                "jar",
                "--file",
                "redpanda.jar",
                "--keys",
                keys.toString(),
                "--port",
                Integer.toString(port))
            .directory(directory.toFile())
            .redirectErrorStream(true)
            .redirectOutput(log.toFile())
            .start();
    if (!tool.waitFor(60, TimeUnit.SECONDS)) {
      tool.destroyForcibly().waitFor();
    }
    assertThat(tool.exitValue()).as(Files.readString(log)).isZero();
  }

  private static String quoted(List<byte[]> values) {
    return String.join(
        ",",
        values.stream().map(v -> "\"" + Base64.getEncoder().encodeToString(v) + "\"").toList());
  }

  private static String member(Path directory, int port, String name) throws IOException {
    Path settings = directory.resolve("data/localSettings" + port + ".json");
    var value = JsonParser.parseString(Files.readString(settings)).getAsJsonObject().get(name);
    return value == null ? null : value.getAsString();
  }

  private static int freePort() throws IOException {
    try (ServerSocket socket = new ServerSocket(0)) {
      socket.setReuseAddress(true);
      return socket.getLocalPort();
    }
  }
}
