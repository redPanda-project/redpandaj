package im.redpanda.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.gson.Gson;
import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import im.redpanda.crypto.policy.SuiteRule;
import im.redpanda.crypto.policy.SuiteState;
import im.redpanda.crypto.policy.TestPolicies;
import im.redpanda.crypto.policy.TestRoots;
import im.redpanda.crypto.suite.RootPurpose;
import im.redpanda.testutil.TestNodeProcess;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Running nodes with the protocol 24 switch: their links, and what a protocol 23 node sees. */
class Protocol24LinksE2EIT {

  private static final String SWITCH = "redpanda.protocol24";
  private static final String TEST_ROOT = "redpanda.testRoot";
  private static final Pattern ESTABLISHED =
      Pattern.compile("protocol 24 link established with (\\S+):(\\d+), fingerprint (\\w+)");
  private static final Pattern OWN = Pattern.compile("new key bundle: fingerprint (\\w+)");
  private static final Duration STARTUP = Duration.ofSeconds(60);

  @TempDir Path workDir;

  private final List<TestNodeProcess> nodes = new ArrayList<>();
  private final List<Integer> ports = new ArrayList<>();
  private final List<Relay> relays = new ArrayList<>();
  private String switchBefore;
  private String rootBefore;

  @BeforeEach
  void remember() {
    switchBefore = System.getProperty(SWITCH);
    rootBefore = System.getProperty(TEST_ROOT);
  }

  @AfterEach
  void stopAll() throws Exception {
    for (TestNodeProcess node : nodes) {
      node.close();
    }
    for (Relay relay : relays) {
      relay.close();
    }
    restore(SWITCH, switchBefore);
    restore(TEST_ROOT, rootBefore);
  }

  @Test
  void twoNodesKeepOneLinkUnderTheBaselinePolicy() throws Exception {
    System.setProperty(TEST_ROOT, vectorRoot().toString());

    Pair pair = startPair();
    // longer than the 65 s after which a link without PONG is closed
    Thread.sleep(Duration.ofSeconds(75).toMillis());

    assertOneLink(pair);
  }

  @Test
  @Tag("pr")
  void twoNodesConnectWithTheSecondLinkSuiteWhenThePolicyAllowsNoOther() throws Exception {
    System.setProperty(TEST_ROOT, onlySecondSuiteRoot().toString());

    Pair pair = startPair();
    // two rounds of PING and PONG
    Thread.sleep(Duration.ofSeconds(3).toMillis());

    assertOneLink(pair);
  }

  @Test
  void nodeWithTheSwitchGivesUpDiallingOneWithoutAndThatOneKeepsItsConnection() throws Exception {
    System.setProperty(TEST_ROOT, vectorRoot().toString());
    TestNodeProcess third = start("c", freePort(), false, "", 1);
    Relay toThird = relay(third);
    TestNodeProcess without = start("b", freePort(), false, toThird.address(), 1);
    await(() -> toThird.connections.size() == 1, without);
    Relay toWithout = relay(without);

    TestNodeProcess with = start("a", freePort(), true, toWithout.address(), 1);

    assertRefusedAFewTimes(toWithout, with, without);
    assertStillOpen(toThird);
    assertQuiet(with, without, third);
  }

  @Test
  void nodeWithoutTheSwitchGivesUpDiallingOneWithAndKeepsItsOtherConnection() throws Exception {
    System.setProperty(TEST_ROOT, vectorRoot().toString());
    TestNodeProcess third = start("c", freePort(), false, "", 1);
    Relay toThird = relay(third);
    TestNodeProcess with = start("a", freePort(), true, "", 1);
    awaitOutput(with, "new key bundle:");
    Relay toWith = relay(with);

    TestNodeProcess without =
        start("b", freePort(), false, toThird.address() + "," + toWith.address(), 2);

    assertRefusedAFewTimes(toWith, without, with);
    // nothing is answered: no key work for a protocol 23 hello
    assertThat(toWith.connections).allSatisfy(c -> assertThat(c.back.get()).isZero());
    assertStillOpen(toThird);
    assertQuiet(with, without, third);
  }

  private record Pair(TestNodeProcess first, TestNodeProcess second, int firstPort) {}

  private Pair startPair() throws Exception {
    int firstPort = freePort();
    TestNodeProcess first = start("first", firstPort, true, "", 1);
    awaitOutput(first, "new key bundle:");
    TestNodeProcess second = start("second", freePort(), true, "127.0.0.1:" + firstPort, 1);
    awaitOutput(first, "protocol 24 link established");
    awaitOutput(second, "protocol 24 link established");
    return new Pair(first, second, firstPort);
  }

  private void assertOneLink(Pair pair) {
    List<String[]> atFirst = links(pair.first());
    List<String[]> atSecond = links(pair.second());
    assertThat(atFirst).as(pair.first().getCombinedOutput()).hasSize(1);
    assertThat(atSecond).as(pair.second().getCombinedOutput()).hasSize(1);
    assertThat(atSecond.get(0)[1]).isEqualTo(Integer.toString(pair.firstPort()));
    assertThat(atFirst.get(0)[2]).isEqualTo(ownFingerprint(pair.second()));
    assertThat(atSecond.get(0)[2]).isEqualTo(ownFingerprint(pair.first()));
    assertQuiet(pair.first(), pair.second());
  }

  private static List<String[]> links(TestNodeProcess node) {
    Matcher matcher = ESTABLISHED.matcher(node.getCombinedOutput());
    List<String[]> found = new ArrayList<>();
    while (matcher.find()) {
      found.add(new String[] {matcher.group(1), matcher.group(2), matcher.group(3)});
    }
    return found;
  }

  private static String ownFingerprint(TestNodeProcess node) {
    Matcher matcher = OWN.matcher(node.getCombinedOutput());
    assertThat(matcher.find()).as(node.getCombinedOutput()).isTrue();
    return matcher.group(1);
  }

  /** The dials end: a seed that never identified itself is dropped after five attempts. */
  private void assertRefusedAFewTimes(Relay relay, TestNodeProcess dialer, TestNodeProcess other)
      throws Exception {
    await(() -> !relay.connections.isEmpty(), dialer);
    long deadline = System.nanoTime() + Duration.ofSeconds(90).toNanos();
    int seen = 0;
    long since = System.nanoTime();
    // the pauses between two passes of the dialling thread are at most 4 s
    while (System.nanoTime() - since < Duration.ofSeconds(12).toNanos()) {
      assertThat(System.nanoTime()).as(dialer.getCombinedOutput()).isLessThan(deadline);
      if (relay.connections.size() != seen) {
        seen = relay.connections.size();
        since = System.nanoTime();
      }
      Thread.sleep(200);
    }
    assertThat(seen).as(dialer.getCombinedOutput()).isBetween(1, 6);
    assertThat(relay.connections)
        .as(other.getCombinedOutput())
        .allSatisfy(
            c -> {
              assertThat(c.closedAfterMillis()).isBetween(0L, 2000L);
              assertThat(c.back.get()).isLessThan(100);
            });
  }

  private static void assertStillOpen(Relay relay) {
    assertThat(relay.connections).hasSize(1);
    assertThat(relay.connections.get(0).closedAfterMillis()).isEqualTo(-1);
  }

  private static void assertQuiet(TestNodeProcess... all) {
    for (TestNodeProcess node : all) {
      assertThat(node.getCombinedOutput())
          .doesNotContain(" ERROR ")
          .doesNotContain("CancelledKeyException")
          .doesNotContain("protocol 24 timer failed")
          .doesNotContainPattern("protocol 24 link with \\S+ failed");
    }
  }

  private TestNodeProcess start(
      String name, int port, boolean protocol24, String seeds, int minConnections)
      throws Exception {
    System.setProperty(SWITCH, Boolean.toString(protocol24));
    Path directory = Files.createDirectory(workDir.resolve(name));
    TestNodeProcess node = TestNodeProcess.start(directory, port, seeds, minConnections);
    nodes.add(node);
    ports.add(port);
    assertThat(node.awaitReady(STARTUP)).as(node.getCombinedOutput()).isTrue();
    return node;
  }

  private Relay relay(TestNodeProcess target) throws IOException {
    Relay relay = new Relay(ports.get(nodes.indexOf(target)));
    relays.add(relay);
    return relay;
  }

  private static void awaitOutput(TestNodeProcess node, String text) throws InterruptedException {
    await(() -> node.getCombinedOutput().contains(text), node);
  }

  private static void await(BooleanSupplier condition, TestNodeProcess node)
      throws InterruptedException {
    long deadline = System.nanoTime() + STARTUP.toNanos();
    while (!condition.getAsBoolean()) {
      assertThat(System.nanoTime()).as(node.getCombinedOutput()).isLessThan(deadline);
      Thread.sleep(100);
    }
  }

  private Path vectorRoot() throws IOException {
    Path file = workDir.resolve("root.json");
    try (InputStream in =
        getClass().getResourceAsStream("/crypto-vectors/policy-root-testnet.json")) {
      Files.copy(in, file);
    }
    return file;
  }

  /** The vector root with a baseline in which only L-H2 may be used for links, signed here. */
  private Path onlySecondSuiteRoot() throws Exception {
    TestPolicies policies = new TestPolicies(TestRoots.TESTNET);
    // the baseline rules start with L-H1 and L-H2
    List<SuiteRule> rules = new ArrayList<>(TestPolicies.baselineRules());
    rules.set(0, TestPolicies.rule(TestPolicies.L_H1, SuiteState.FORBIDDEN));
    rules.set(1, TestPolicies.rule(TestPolicies.L_H2, SuiteState.PREFERRED));
    byte[] content = policies.bytes(1, 0, rules, TestPolicies.SIG_SETS);
    // a node verifies for real, so the faked SLH-DSA of TestPolicies will not do
    byte[] signed =
        policies.wrap(
            content,
            TestPolicies.SUITES
                .rootProfile(policies.root.profileId())
                .orElseThrow()
                .sign(policies.root.privateKeys(), RootPurpose.POLICY, content));
    // the vector file with the key pair these policies are signed with
    Path file = vectorRoot();
    JsonObject json = JsonParser.parseString(Files.readString(file)).getAsJsonObject();
    JsonArray keys = new JsonArray();
    policies.root.encodedPublicKeys().forEach(k -> keys.add(Base64.getEncoder().encodeToString(k)));
    json.add("publicKeys", keys);
    json.addProperty("signedBaseline", Base64.getEncoder().encodeToString(signed));
    Files.writeString(file, new Gson().toJson(json), StandardCharsets.UTF_8);
    return file;
  }

  private static void restore(String property, String value) {
    if (value == null) {
      System.clearProperty(property);
    } else {
      System.setProperty(property, value);
    }
  }

  private static int freePort() throws IOException {
    try (ServerSocket socket = new ServerSocket(0)) {
      return socket.getLocalPort();
    }
  }

  /** Stands between two nodes and records the connections that pass. */
  private static final class Relay implements AutoCloseable {

    private static final class Connection {
      final long opened = System.nanoTime();
      final AtomicLong back = new AtomicLong();
      volatile long closed;

      long closedAfterMillis() {
        return closed == 0 ? -1 : Duration.ofNanos(closed - opened).toMillis();
      }
    }

    final List<Connection> connections = new CopyOnWriteArrayList<>();
    private final List<Socket> sockets = new CopyOnWriteArrayList<>();
    private final ServerSocket server;

    Relay(int targetPort) throws IOException {
      server = new ServerSocket(0, 50, InetAddress.getByName("127.0.0.1"));
      daemon(() -> accept(targetPort));
    }

    String address() {
      return "127.0.0.1:" + server.getLocalPort();
    }

    private void accept(int targetPort) {
      try {
        while (true) {
          Socket from = server.accept();
          sockets.add(from);
          Connection connection = new Connection();
          connections.add(connection);
          Socket to = new Socket("127.0.0.1", targetPort);
          sockets.add(to);
          daemon(() -> copy(from, to, new AtomicLong(), connection));
          daemon(() -> copy(to, from, connection.back, connection));
        }
      } catch (IOException e) {
        // closed at the end of the test
      }
    }

    private static void copy(Socket from, Socket to, AtomicLong count, Connection connection) {
      try (from;
          to) {
        InputStream in = from.getInputStream();
        OutputStream out = to.getOutputStream();
        byte[] buffer = new byte[4096];
        for (int read = in.read(buffer); read >= 0; read = in.read(buffer)) {
          count.addAndGet(read);
          out.write(buffer, 0, read);
          out.flush();
        }
      } catch (IOException e) {
        // either side is gone
      } finally {
        if (connection.closed == 0) {
          connection.closed = System.nanoTime();
        }
      }
    }

    private static void daemon(Runnable task) {
      Thread thread = new Thread(task);
      thread.setDaemon(true);
      thread.start();
    }

    @Override
    public void close() throws IOException {
      server.close();
      for (Socket socket : sockets) {
        socket.close();
      }
    }
  }
}
