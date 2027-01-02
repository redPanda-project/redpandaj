package im.redpanda.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.BufferedReader;
import java.io.File;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Several nodes in one process, started from the setting {@code redpanda.nodes}. */
@Tag("pr")
public class SeveralNodesE2EIT {

  private static final int NODES = 3;
  private static final Duration LIMIT = Duration.ofSeconds(90);
  private static final Pattern STARTED =
      Pattern.compile("started node with KademliaId: (\\S+) port: (\\d+)");

  @TempDir public File temporaryFolder;

  @Test
  void theNodesOfOneProcessConnectLogCleanlyAndKeepTheirIdentities() throws Exception {
    Path dir = temporaryFolder.toPath();
    int port = freePorts();

    Set<String> first;
    try (Child child = Child.start(dir, port)) {
      first = child.awaitNodes(port);
      child.awaitAllConnected(first);
      deleteNodeGraphs(dir, port, NODES);
      assertThat(child.terminate()).as(child.output()).isEqualTo(128 + 15);
      assertNodeGraphs(dir, port, NODES);
      child.assertNoIssues();
    }
    for (int i = 1; i < NODES; i++) {
      assertThat(dir.resolve("data/peers" + (port + i) + ".json")).exists();
    }
    assertThat(dir.resolve("data/peers.json")).exists();

    try (Child child = Child.start(dir, port)) {
      assertThat(child.awaitNodes(port)).isEqualTo(first);
      assertThat(child.terminate()).as(child.output()).isEqualTo(128 + 15);
    }
  }

  @Test
  void aSecondNodeOnATakenPortEndsTheProcessAndTheFirstIsSaved() throws Exception {
    startWithATakenPort(1);
  }

  @Test
  void aThirdNodeOnATakenPortEndsTheProcessAndBothRunningOnesAreSaved() throws Exception {
    startWithATakenPort(2);
  }

  /** The node with number {@code blocked}, counted from 0, finds its port taken. */
  private void startWithATakenPort(int blocked) throws Exception {
    Path dir = temporaryFolder.toPath();
    int port = freePorts();

    try (ServerSocket taken = new ServerSocket(port + blocked);
        Child child = Child.start(dir, port, "-Dredpanda.furtherPortWaitMillis=5000")) {
      // while the blocked node waits for its port
      deleteNodeGraphs(dir, port, blocked);
      assertThat(child.awaitExit()).as(child.output()).isEqualTo(1);
      assertThat(child.output()).contains("could not start node " + (blocked + 1) + " of " + NODES);
    }
    assertNodeGraphs(dir, port, blocked);
  }

  private static Path nodeGraph(Path dir, int port) {
    return dir.resolve("data/nodeGraph" + port + ".json");
  }

  /**
   * A node writes its graph as soon as it runs and then only after a quarter of an hour or when it
   * is saved at the end. Removing the first file shows whether the second one happens.
   */
  private static void deleteNodeGraphs(Path dir, int port, int nodes)
      throws IOException, InterruptedException {
    long deadline = System.nanoTime() + LIMIT.toNanos();
    for (int i = 0; i < nodes; i++) {
      while (!Files.exists(nodeGraph(dir, port + i))) {
        assertThat(System.nanoTime()).as("no node graph in time").isLessThan(deadline);
        TimeUnit.MILLISECONDS.sleep(20);
      }
      Files.delete(nodeGraph(dir, port + i));
    }
  }

  private static void assertNodeGraphs(Path dir, int port, int nodes) {
    for (int i = 0; i < nodes; i++) {
      assertThat(nodeGraph(dir, port + i)).exists();
    }
  }

  /** The first of {@link #NODES} free ports in a row. */
  private static int freePorts() throws IOException {
    while (true) {
      List<ServerSocket> sockets = new ArrayList<>();
      try {
        sockets.add(new ServerSocket(0));
        int from = sockets.get(0).getLocalPort();
        for (int i = 1; i < NODES; i++) {
          sockets.add(new ServerSocket(from + i));
        }
        return from;
      } catch (IOException | IllegalArgumentException taken) {
        // try another one
      } finally {
        for (ServerSocket socket : sockets) {
          socket.close();
        }
      }
    }
  }

  private static final class Child implements AutoCloseable {
    private final Process process;
    private final StringBuilder output = new StringBuilder();
    private final BlockingQueue<String> lines = new LinkedBlockingQueue<>();
    private final Thread reader;

    private Child(Process process) {
      this.process = process;
      reader = Thread.ofPlatform().daemon().start(this::read);
    }

    static Child start(Path dir, int port, String... vmOptions) throws IOException {
      List<String> command =
          new ArrayList<>(
              List.of(
                  Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                  "-Dlog4j.configurationFile="
                      + Path.of("src/test/resources/log4j2.xml").toAbsolutePath(),
                  "-Dredpanda.nodes=" + NODES,
                  "-Dredpanda.knownNodes=127.0.0.1:" + port,
                  "-Dredpanda.peerListRequestIntervalMillis=500",
                  "-cp",
                  System.getProperty("java.class.path")));
      command.addAll(List.of(vmOptions));
      command.add("im.redpanda.SeveralNodesLauncher");
      ProcessBuilder builder = new ProcessBuilder(command);
      builder.directory(dir.toFile());
      builder.redirectErrorStream(true);
      builder.environment().put("PORT", Integer.toString(port));
      return new Child(builder.start());
    }

    private void read() {
      try (BufferedReader in =
          new BufferedReader(
              new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
        for (String line = in.readLine(); line != null; line = in.readLine()) {
          synchronized (output) {
            output.append(line).append('\n');
          }
          lines.add(line);
        }
      } catch (IOException ended) {
        // the process is gone
      }
    }

    String output() {
      synchronized (output) {
        return output.toString();
      }
    }

    private String nextLine(long deadline) throws InterruptedException {
      String line = lines.poll(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
      assertThat(line).as("no further output in time:%n%s", output()).isNotNull();
      return line;
    }

    /** The ids of the nodes, once all have started, each on the port of its number. */
    Set<String> awaitNodes(int port) throws InterruptedException {
      long deadline = System.nanoTime() + LIMIT.toNanos();
      Set<String> ids = new HashSet<>();
      Set<Integer> ports = new HashSet<>();
      while (ids.size() < NODES) {
        Matcher matcher = STARTED.matcher(nextLine(deadline));
        if (matcher.find()) {
          ids.add(matcher.group(1));
          ports.add(Integer.parseInt(matcher.group(2)));
        }
      }
      assertThat(ports).containsExactlyInAnyOrder(port, port + 1, port + 2);
      return ids;
    }

    /** Asks again until every node names every other one. */
    void awaitAllConnected(Set<String> ids) throws IOException, InterruptedException {
      long deadline = System.nanoTime() + LIMIT.toNanos();
      PrintStream in = new PrintStream(process.getOutputStream(), true, StandardCharsets.UTF_8);
      Set<String> complete = new HashSet<>();
      while (!complete.equals(ids)) {
        complete.clear();
        in.println("peers");
        for (int answers = 0; answers < NODES; ) {
          String line = nextLine(deadline);
          if (!line.startsWith("NODE_PEERS ")) {
            continue;
          }
          answers++;
          List<String> words = List.of(line.split(" "));
          Set<String> others = new HashSet<>(ids);
          others.remove(words.get(1));
          if (words.subList(2, words.size()).containsAll(others)) {
            complete.add(words.get(1));
          }
        }
        // a pause between two questions; the deadline above is what limits the wait
        TimeUnit.MILLISECONDS.sleep(200);
      }
    }

    /** Sends SIGTERM and returns the exit code. */
    int terminate() throws InterruptedException {
      // not Process.destroy(): that closes the output stream as well
      process.toHandle().destroy();
      return awaitExit();
    }

    int awaitExit() throws InterruptedException {
      assertThat(process.waitFor(LIMIT.toSeconds(), TimeUnit.SECONDS)).as(output()).isTrue();
      reader.join(LIMIT.toMillis());
      return process.exitValue();
    }

    void assertNoIssues() {
      assertThat(output().lines())
          // the Java runtime's own notes about the libraries, not lines of the node's log
          .filteredOn(line -> !line.startsWith("WARNING: "))
          .filteredOn(
              line -> line.contains("ERROR") || line.contains("WARN") || line.contains("Exception"))
          .singleElement()
          .asString()
          .endsWith(
              " - "
                  + NODES
                  + " nodes in one process: for labs and tests only, keep these nodes out of the"
                  + " public network");
    }

    @Override
    public void close() {
      process.destroyForcibly();
    }
  }
}
