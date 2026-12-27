package im.redpanda.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.gson.Gson;
import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import im.redpanda.crypto.policy.SuiteRule;
import im.redpanda.crypto.policy.SuiteState;
import im.redpanda.crypto.policy.TestPolicies;
import im.redpanda.crypto.policy.TestRoots;
import im.redpanda.crypto.suite.RootPurpose;
import im.redpanda.testutil.TestNodeProcess;
import java.io.IOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;

/**
 * Five nodes with the protocol 24 switch and a test root, each with the other four as seeds. A
 * policy is loaded into one of them with {@code PolicyTool load}.
 *
 * <p>Runs only with {@code RP_LAB=1}, as it takes minutes; {@link #theNetStaysStable()} also needs
 * {@code RP_LONG_RUN_MINUTES}.
 */
@EnabledIfEnvironmentVariable(named = "RP_LAB", matches = "1")
class Protocol24PolicyE2EIT {

  private static final int NODES = 5;
  private static final Duration STARTUP = Duration.ofSeconds(60);
  private static final Duration LINKED = Duration.ofMinutes(3);
  // a link is renewed up to 120 s after a node has applied the policy
  private static final Duration CONVERGED = Duration.ofMinutes(4);
  private static final Duration SAMPLE = Duration.ofSeconds(30);

  private static final Pattern STATUS =
      Pattern.compile(
          "NODE_LINKS epoch=(\\d+) seq=(\\d+) own=(\\w+) skipped=(\\d+) refused=(\\d+)"
              + " links=(\\S*)");

  /** As the baseline of the test root: the first suites first. */
  private static final List<SuiteRule> FIRST_ORDER = TestPolicies.baselineRules();

  /** The other LINK and ONION suite first. */
  private static final List<SuiteRule> SECOND_ORDER =
      List.of(
          TestPolicies.rule(TestPolicies.L_H2, SuiteState.PREFERRED),
          TestPolicies.rule(TestPolicies.L_H1, SuiteState.ACTIVE),
          TestPolicies.rule(TestPolicies.O_C2, SuiteState.PREFERRED),
          TestPolicies.rule(TestPolicies.O_C1, SuiteState.ACTIVE),
          TestPolicies.rule(TestPolicies.E_C1, SuiteState.PREFERRED));

  private record Status(
      long epoch, long seq, String own, long skipped, long refused, List<String> links) {}

  @TempDir Path workDir;

  private final TestPolicies policies = new TestPolicies(TestRoots.TESTNET);
  private final List<TestNodeProcess> nodes = new ArrayList<>();
  private final List<Integer> ports = new ArrayList<>();
  private final List<Long> pids = new ArrayList<>();
  private String switchBefore;
  private String rootBefore;
  private Path root;
  private long started;

  @BeforeEach
  void startNodes() throws Exception {
    switchBefore = System.getProperty("redpanda.protocol24");
    rootBefore = System.getProperty("redpanda.testRoot");
    root = writeRoot();
    System.setProperty("redpanda.protocol24", "true");
    System.setProperty("redpanda.testRoot", root.toString());
    Path logging = writeLogging();
    ports.addAll(freePorts(NODES));
    started = System.nanoTime();
    for (int i = 0; i < NODES; i++) {
      int own = ports.get(i);
      String seeds =
          ports.stream()
              .filter(port -> port != own)
              .map(port -> "127.0.0.1:" + port)
              .collect(Collectors.joining(","));
      TestNodeProcess node =
          TestNodeProcess.start(
              Files.createDirectory(workDir.resolve("node" + (i + 1))),
              own,
              seeds,
              NODES - 1,
              "-Dlog4j.configurationFile=" + logging,
              "-Xmx256m");
      nodes.add(node);
      pids.add(node.pid());
      assertThat(node.awaitReady(STARTUP)).as(node.getCombinedOutput()).isTrue();
    }
  }

  @AfterEach
  void stopAll() throws Exception {
    for (TestNodeProcess node : nodes) {
      node.close();
    }
    restore("redpanda.protocol24", switchBefore);
    restore("redpanda.testRoot", rootBefore);
  }

  @Test
  void aPolicyLoadedIntoOneNodeReachesTheNetAndAsWellTheWayBack() throws Exception {
    List<Status> before = awaitMesh(1, "L-H1");
    log("all %d pairs linked with L-H1 after %s", NODES * (NODES - 1) / 2, since(started));

    List<Status> second = loadAndAwait(0, 2, SECOND_ORDER, "L-H2", before);
    loadAndAwait(2, 3, FIRST_ORDER, "L-H1", second);

    assertNothingWrong();
  }

  @Test
  @EnabledIfEnvironmentVariable(named = "RP_LONG_RUN_MINUTES", matches = "\\d+")
  void theNetStaysStable() throws Exception {
    Duration length = Duration.ofMinutes(Long.parseLong(System.getenv("RP_LONG_RUN_MINUTES")));
    List<Status> before = awaitMesh(1, "L-H1");
    loadAndAwait(0, 2, SECOND_ORDER, "L-H2", before);
    // what closes a duplicate or an old link has happened by then
    Thread.sleep(Duration.ofSeconds(15).toMillis());

    long established = count("protocol 24 link established");
    long closed = count("protocol 24 link with \\S+ closed");
    List<Long> first = memory();
    List<Long> most = new ArrayList<>(first);
    List<Long> last = first;
    int samples = 0;
    int incomplete = 0;
    long begin = System.nanoTime();
    while (System.nanoTime() - begin < length.toNanos()) {
      Thread.sleep(Math.min(SAMPLE.toMillis(), length.toMillis()));
      samples++;
      List<Status> now = statuses();
      boolean complete = isMesh(now, 2, "L-H2");
      incomplete += complete ? 0 : 1;
      last = memory();
      for (int i = 0; i < NODES; i++) {
        most.set(i, Math.max(most.get(i), last.get(i)));
      }
      log(
          "%s: links %s, new %d, closed %d, ERROR %d, WARN %d, skipped %d, refused %d, RSS MB %s",
          since(begin),
          complete ? "complete" : "INCOMPLETE " + now,
          count("protocol 24 link established") - established,
          count("protocol 24 link with \\S+ closed") - closed,
          count(" ERROR "),
          count(" WARN "),
          now.stream().mapToLong(Status::skipped).sum(),
          now.stream().mapToLong(Status::refused).sum(),
          last);
    }
    log(
        "summary after %s: %d checks, %d with missing links, %d new links, %d closed links,"
            + " %d ERROR lines, %d WARN lines, RSS MB at first %s, at most %s, at the end %s",
        since(begin),
        samples,
        incomplete,
        count("protocol 24 link established") - established,
        count("protocol 24 link with \\S+ closed") - closed,
        count(" ERROR "),
        count(" WARN "),
        first,
        most,
        last);

    assertThat(incomplete).isZero();
    assertThat(count("protocol 24 link established")).isEqualTo(established);
    assertThat(count("protocol 24 link with \\S+ closed")).isEqualTo(closed);
    assertNothingWrong();
  }

  /** Loads a new policy into one node and waits until the whole net has followed it. */
  private List<Status> loadAndAwait(
      int into, long epoch, List<SuiteRule> rules, String suite, List<Status> before)
      throws Exception {
    Path policy = workDir.resolve("policy" + epoch + ".bin");
    Files.write(policy, signed(epoch, rules));
    long begin = System.nanoTime();
    Path output = workDir.resolve("tool" + epoch + ".log");
    Process tool =
        new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp",
                System.getProperty("java.class.path"),
                "im.redpanda.updater.PolicyTool",
                "load",
                "--policy",
                policy.toString(),
                "--root",
                root.toString(),
                "--node",
                "127.0.0.1:" + ports.get(into),
                "--fingerprint",
                before.get(into).own())
            .redirectErrorStream(true)
            .redirectOutput(output.toFile())
            .start();
    try {
      assertThat(tool.waitFor(60, TimeUnit.SECONDS)).isTrue();
    } finally {
      tool.destroyForcibly();
    }
    String said = Files.readString(output);
    assertThat(tool.exitValue()).as(said).isZero();
    log(
        "policy of epoch %d loaded into node %d and confirmed after %s",
        epoch, into + 1, since(begin));

    long[] applied = new long[NODES];
    long[] bundled = new long[NODES];
    long deadline = begin + CONVERGED.toNanos();
    while (true) {
      List<Status> now = statuses();
      for (int i = 0; i < NODES; i++) {
        if (applied[i] == 0 && now.get(i).epoch() == epoch) {
          applied[i] = System.nanoTime() - begin;
        }
        if (bundled[i] == 0
            && now.get(i).epoch() == epoch
            && now.get(i).seq() > before.get(i).seq()) {
          bundled[i] = System.nanoTime() - begin;
        }
      }
      if (Arrays.stream(bundled).allMatch(t -> t > 0) && isMesh(now, epoch, suite)) {
        log("epoch %d applied by node 1 to 5 after (s) %s", epoch, seconds(applied));
        log("epoch %d new own bundle at node 1 to 5 after (s) %s", epoch, seconds(bundled));
        log("epoch %d all pairs linked with %s after %s", epoch, suite, since(begin));
        for (int i = 0; i < NODES; i++) {
          log(
              "node %d: seq %d -> %d, skipped %d, refused %d",
              i + 1,
              before.get(i).seq(),
              now.get(i).seq(),
              now.get(i).skipped(),
              now.get(i).refused());
        }
        assertNothingWrong();
        return now;
      }
      assertThat(System.nanoTime())
          .as("epoch %d: %s%n%s", epoch, now, outputs())
          .isLessThan(deadline);
      Thread.sleep(250);
    }
  }

  private List<Status> awaitMesh(long epoch, String suite) throws Exception {
    long deadline = System.nanoTime() + LINKED.toNanos();
    while (true) {
      List<Status> now = statuses();
      if (now.stream().allMatch(s -> s.seq() > 0) && isMesh(now, epoch, suite)) {
        return now;
      }
      assertThat(System.nanoTime()).as("%s%n%s", now, outputs()).isLessThan(deadline);
      Thread.sleep(500);
    }
  }

  /** Every node has the epoch and exactly one link with the suite to each of the other nodes. */
  private static boolean isMesh(List<Status> all, long epoch, String suite) {
    for (Status node : all) {
      Set<String> others =
          all.stream()
              .filter(other -> other != node)
              .map(other -> other.own().substring(0, Math.min(16, other.own().length())))
              .collect(Collectors.toSet());
      List<String[]> links = node.links().stream().map(link -> link.split("/")).toList();
      if (node.epoch() != epoch
          || links.size() != all.size() - 1
          || !links.stream().map(link -> link[0]).collect(Collectors.toSet()).equals(others)
          || !links.stream().allMatch(link -> link[1].equals(suite))) {
        return false;
      }
    }
    return true;
  }

  private List<Status> statuses() throws Exception {
    int[] seen = new int[NODES];
    for (int i = 0; i < NODES; i++) {
      seen[i] = matches(nodes.get(i)).size();
      nodes.get(i).send("links");
    }
    List<Status> all = new ArrayList<>();
    for (int i = 0; i < NODES; i++) {
      long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
      List<Status> found = matches(nodes.get(i));
      while (found.size() <= seen[i]) {
        assertThat(System.nanoTime()).as(nodes.get(i).getCombinedOutput()).isLessThan(deadline);
        Thread.sleep(20);
        found = matches(nodes.get(i));
      }
      all.add(found.get(found.size() - 1));
    }
    return all;
  }

  private static List<Status> matches(TestNodeProcess node) {
    Matcher matcher = STATUS.matcher(node.getStdout());
    List<Status> found = new ArrayList<>();
    while (matcher.find()) {
      found.add(
          new Status(
              Long.parseLong(matcher.group(1)),
              Long.parseLong(matcher.group(2)),
              matcher.group(3),
              Long.parseLong(matcher.group(4)),
              Long.parseLong(matcher.group(5)),
              matcher.group(6).isEmpty() ? List.of() : List.of(matcher.group(6).split(","))));
    }
    return found;
  }

  /** No restart, no command not taken, no error. */
  private void assertNothingWrong() throws Exception {
    List<Status> now = statuses();
    for (int i = 0; i < NODES; i++) {
      TestNodeProcess node = nodes.get(i);
      String output = node.getCombinedOutput();
      assertThat(node.isAlive()).as(output).isTrue();
      assertThat(node.pid()).isEqualTo(pids.get(i));
      assertThat(output.split("NODE_READY", -1)).hasSize(2);
      assertThat(now.get(i).skipped()).as("unknown or wrong-direction frames%n%s", output).isZero();
      assertThat(now.get(i).refused()).as("commands not taken%n%s", output).isZero();
      assertThat(output)
          .doesNotContain(" ERROR ")
          .doesNotContain("CancelledKeyException")
          .doesNotContain("protocol 24 timer failed")
          .doesNotContainPattern("protocol 24 link with \\S+ failed");
    }
  }

  private long count(String pattern) {
    Pattern compiled = Pattern.compile(pattern);
    return nodes.stream()
        .mapToLong(node -> compiled.matcher(node.getCombinedOutput()).results().count())
        .sum();
  }

  /** The resident set of each node in MB, from /proc; 0 where there is none. */
  private List<Long> memory() throws IOException {
    List<Long> all = new ArrayList<>();
    for (TestNodeProcess node : nodes) {
      Path status = Path.of("/proc", Long.toString(node.pid()), "status");
      long kb =
          !Files.exists(status)
              ? 0
              : Files.readAllLines(status).stream()
                  .filter(line -> line.startsWith("VmRSS:"))
                  .mapToLong(line -> Long.parseLong(line.replaceAll("\\D", "")))
                  .sum();
      all.add(kb / 1024);
    }
    return all;
  }

  /** The last part of each log, for a failure. */
  private String outputs() {
    StringBuilder all = new StringBuilder();
    for (int i = 0; i < nodes.size(); i++) {
      String output = nodes.get(i).getCombinedOutput();
      all.append("---- node ")
          .append(i + 1)
          .append(System.lineSeparator())
          .append(output.substring(Math.max(0, output.length() - 6000)));
    }
    return all.toString();
  }

  private byte[] signed(long epoch, List<SuiteRule> rules) throws Exception {
    byte[] content = policies.bytes(epoch, 0, rules, TestPolicies.SIG_SETS);
    // a node verifies for real, so the faked SLH-DSA of TestPolicies will not do
    return policies.wrap(
        content,
        TestPolicies.SUITES
            .rootProfile(policies.root.profileId())
            .orElseThrow()
            .sign(policies.root.privateKeys(), RootPurpose.POLICY, content));
  }

  private Path writeRoot() throws Exception {
    JsonObject json = new JsonObject();
    json.addProperty("format", "redpanda-policy-root");
    json.addProperty("version", 1);
    json.addProperty("rootProfile", policies.root.profileId());
    json.addProperty("minPolicyEpoch", 1);
    JsonArray keys = new JsonArray();
    policies.root.encodedPublicKeys().forEach(k -> keys.add(Base64.getEncoder().encodeToString(k)));
    json.add("publicKeys", keys);
    json.addProperty("signedBaseline", Base64.getEncoder().encodeToString(signed(1, FIRST_ORDER)));
    Path file = workDir.resolve("root.json");
    Files.writeString(file, new Gson().toJson(json), StandardCharsets.UTF_8);
    return file;
  }

  /** As the logging of the other tests, with the reasons of closed links. */
  private Path writeLogging() throws IOException {
    Path file = workDir.resolve("log4j2.xml");
    Files.writeString(
        file,
        """
        <?xml version="1.0" encoding="UTF-8"?>
        <Configuration status="WARN">
          <Appenders>
            <Console name="Console" target="SYSTEM_OUT">
              <PatternLayout pattern="%d{HH:mm:ss.SSS} [%t] %-5level %c{1.} - %msg%n"/>
            </Console>
          </Appenders>
          <Loggers>
            <Logger name="im.redpanda.transport" level="debug"/>
            <Root level="info">
              <AppenderRef ref="Console"/>
            </Root>
          </Loggers>
        </Configuration>
        """);
    return file.toAbsolutePath();
  }

  private static List<Integer> freePorts(int count) throws IOException {
    List<ServerSocket> sockets = new ArrayList<>();
    try {
      for (int i = 0; i < count; i++) {
        sockets.add(new ServerSocket(0));
      }
      return sockets.stream().map(ServerSocket::getLocalPort).toList();
    } finally {
      for (ServerSocket socket : sockets) {
        socket.close();
      }
    }
  }

  private static void restore(String property, String value) {
    if (value == null) {
      System.clearProperty(property);
    } else {
      System.setProperty(property, value);
    }
  }

  private static String since(long nanos) {
    return "%.1f s".formatted((System.nanoTime() - nanos) / 1e9);
  }

  private static String seconds(long[] nanos) {
    return Arrays.stream(nanos)
        .mapToObj(t -> "%.1f".formatted(t / 1e9))
        .collect(Collectors.joining(", "));
  }

  private static void log(String format, Object... args) {
    System.out.println("[e2e " + LocalTime.now().withNano(0) + "] " + format.formatted(args));
  }
}
