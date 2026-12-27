package im.redpanda.updater;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.crypto.identity.BundleVerifier;
import im.redpanda.crypto.identity.TestSpeakers;
import im.redpanda.crypto.policy.MemoryPolicyStore;
import im.redpanda.crypto.policy.PolicyResult;
import im.redpanda.crypto.policy.PolicyService;
import im.redpanda.crypto.policy.SuiteRule;
import im.redpanda.crypto.policy.SuiteState;
import im.redpanda.crypto.policy.TestPolicies;
import im.redpanda.crypto.policy.TestRoots;
import im.redpanda.crypto.suite.Protocol24Suites;
import im.redpanda.crypto.suite.SuiteRegistry;
import im.redpanda.identity.crypt.SecureRandoms;
import im.redpanda.transport.v24.FrameReaderV24;
import im.redpanda.transport.v24.FrameTypeV24;
import im.redpanda.transport.v24.HandshakeCodecV24;
import im.redpanda.transport.v24.HandshakeRejectedV24;
import im.redpanda.transport.v24.HandshakeV24;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.PrintStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * {@code PolicyTool load} against a node in this JVM that runs the accepting side of the handshake,
 * with TEST KEYS ONLY ({@link TestRoots}) and SLH-DSA faked.
 */
class PolicyLoadTest {

  private static final PolicyLoad.Timing QUICK =
      new PolicyLoad.Timing(Duration.ofSeconds(2), Duration.ofSeconds(2));

  private static final List<SuiteRule> BOTH = rules(SuiteState.PREFERRED, SuiteState.ACTIVE);
  private static final List<SuiteRule> H2_FIRST = rules(SuiteState.ACTIVE, SuiteState.PREFERRED);
  private static final List<SuiteRule> H1_ONLY = rules(SuiteState.PREFERRED, SuiteState.FORBIDDEN);
  private static final List<SuiteRule> H2_ONLY = rules(SuiteState.FORBIDDEN, SuiteState.PREFERRED);

  @TempDir Path directory;

  private final TestPolicies policies = new TestPolicies(TestRoots.TESTNET);
  private final TestSpeakers speakers = new TestSpeakers();
  private final SuiteRegistry registry = registry();
  private final ByteArrayOutputStream out = new ByteArrayOutputStream();
  private final ByteArrayOutputStream err = new ByteArrayOutputStream();
  private final List<AutoCloseable> open = new ArrayList<>();

  @AfterEach
  void close() throws Exception {
    for (AutoCloseable closeable : open) {
      closeable.close();
    }
  }

  private static List<SuiteRule> rules(SuiteState h1, SuiteState h2) {
    return List.of(
        TestPolicies.rule(TestPolicies.L_H1, h1),
        TestPolicies.rule(TestPolicies.L_H2, h2),
        TestPolicies.rule(TestPolicies.O_C1, SuiteState.PREFERRED),
        TestPolicies.rule(TestPolicies.E_C1, SuiteState.PREFERRED));
  }

  /** The suites of the build, the identities of the test and the counting root profile. */
  private SuiteRegistry registry() {
    speakers.now = System.currentTimeMillis() / 1000;
    SuiteRegistry identities = speakers.linkRegistry();
    return SuiteRegistry.builder()
        .from(identities)
        .policyLimits(Protocol24Suites.registry().policyLimits())
        .rootProfile(policies.counting.profile(TestRoots.TESTNET.profileId()))
        .build();
  }

  @Test
  void theHandshakeDeliversThePolicyAndASecondConnectionConfirmsIt() throws Exception {
    Path root = root(BOTH);
    Node node = node(BOTH);
    byte[] next = policies.signed(2, H2_FIRST);

    int code = load(next, root, node.address());

    assertThat(code).as(text(err)).isZero();
    assertThat(node.service.signedPolicy()).isEqualTo(next);
    assertThat(text(out))
        .contains("the node holds the policy of epoch 2")
        .contains("node fingerprint: " + node.fingerprint())
        .contains("not authenticated");
  }

  @Test
  void withoutASuiteInCommonThePolicyGoesAfterTheAlert() throws Exception {
    // the confirmation meets an Alert too: the baseline offers L-H1 only
    Path root = root(H1_ONLY);
    Node node = node(H1_ONLY);
    byte[] next = policies.signed(2, H2_ONLY);

    int code = load(next, root, node.address());

    assertThat(code).as(text(err)).isZero();
    assertThat(node.service.signedPolicy()).isEqualTo(next);
  }

  @Test
  void theNodeOfTheFingerprintGetsThePolicy() throws Exception {
    Path root = root(BOTH);
    Node node = node(BOTH);

    int code =
        load(
            policies.signed(2, H2_FIRST),
            root,
            node.address(),
            "--fingerprint",
            node.fingerprint());

    assertThat(code).as(text(err)).isZero();
    assertThat(node.service.current().epoch()).isEqualTo(2);
  }

  @Test
  void theNodeOfTheFingerprintGetsThePolicyAfterTheAlert() throws Exception {
    Path root = root(H1_ONLY);
    Node node = node(H1_ONLY);

    int code =
        load(
            policies.signed(2, H2_ONLY), root, node.address(), "--fingerprint", node.fingerprint());

    assertThat(code).as(text(err)).isZero();
    assertThat(node.service.current().epoch()).isEqualTo(2);
  }

  @Test
  void anotherNodeThanTheOneOfTheFingerprintGetsNothing() throws Exception {
    Path root = root(BOTH);
    Node node = node(BOTH);

    int code = load(policies.signed(2), root, node.address(), "--fingerprint", "ab".repeat(32));

    assertThat(code).as(text(err)).isEqualTo(PolicyLoad.WRONG_NODE);
    assertThat(text(err)).contains(node.fingerprint());
    node.awaitIdle();
    assertThat(node.offered.get()).isZero();
    assertThat(node.service.current().epoch()).isEqualTo(1);
  }

  @Test
  void anotherNodeGetsNothingWithoutASuiteInCommonEither() throws Exception {
    Path root = root(H1_ONLY);
    Node node = node(H1_ONLY);

    int code =
        load(policies.signed(2, H2_ONLY), root, node.address(), "--fingerprint", "ab".repeat(32));

    assertThat(code).as(text(err)).isEqualTo(PolicyLoad.WRONG_NODE);
    node.awaitIdle();
    assertThat(node.offered.get()).isZero();
    assertThat(node.service.current().epoch()).isEqualTo(1);
  }

  @Test
  void aNodeWithAnotherPolicyOfTheEpochKeepsIt() throws Exception {
    Path root = root(BOTH);
    Node node = node(BOTH);
    byte[] held = policies.signed(2, H2_FIRST);
    node.service.accept(held);

    int code = load(policies.signed(2, BOTH), root, node.address());

    assertThat(code).as(text(err)).isEqualTo(PolicyLoad.SAME_EPOCH_OTHER_POLICY);
    assertThat(node.service.signedPolicy()).isEqualTo(held);
  }

  @Test
  void aNodeWithAHigherEpochSaysSo() throws Exception {
    Path root = root(BOTH);
    Node node = node(BOTH);
    node.service.accept(policies.signed(3, H2_FIRST));

    int code = load(policies.signed(2, BOTH), root, node.address());

    assertThat(code).as(text(err)).isEqualTo(PolicyLoad.HIGHER_EPOCH);
    assertThat(text(err)).contains("epoch 3");
  }

  @Test
  void aHigherEpochIsAlsoFoundWithoutASuiteInCommonWithTheBaseline() throws Exception {
    Path root = root(H1_ONLY);
    Node node = node(H1_ONLY);
    node.service.accept(policies.signed(3, H2_ONLY));

    int code = load(policies.signed(2, BOTH), root, node.address());

    assertThat(code).as(text(err)).isEqualTo(PolicyLoad.HIGHER_EPOCH);
  }

  @Test
  void aNodeThatCannotStoreThePolicyIsNotConfirmed() throws Exception {
    Path root = root(BOTH);
    Node node = node(BOTH);
    node.store.failSave = true;

    int code = load(policies.signed(2, H2_FIRST), root, node.address());

    assertThat(code).as(text(err)).isEqualTo(PolicyLoad.NOT_CONFIRMED);
    assertThat(text(err)).contains("not confirmed");
  }

  @Test
  void anUnreachableNodeIsNotConfirmed() throws Exception {
    Path root = root(BOTH);
    int port;
    try (ServerSocket closed = new ServerSocket(0)) {
      port = closed.getLocalPort();
    }

    int code = load(policies.signed(2), root, "127.0.0.1:" + port);

    assertThat(code).as(text(err)).isEqualTo(PolicyLoad.NOT_CONFIRMED);
    assertThat(text(err)).contains("cannot connect");
  }

  @Test
  void garbageAFrameTooLongAndSilenceAreNotConfirmed() throws Exception {
    Path root = root(BOTH);
    byte[] garbage = new byte[100_000];
    Arrays.fill(garbage, (byte) 0x7f);
    // a ServerHello that claims 2 GiB
    byte[] tooLong = {2, 0x7f, (byte) 0xff, (byte) 0xff, (byte) 0xff};
    for (byte[] answer : List.of(garbage, tooLong, new byte[0])) {
      for (String[] more :
          List.of(new String[0], new String[] {"--fingerprint", "ab".repeat(32)})) {
        String address = rawNode(answer);
        long start = System.nanoTime();

        int code = load(policies.signed(2), root, address, (Object[]) more);

        assertThat(code).as(text(err)).isEqualTo(PolicyLoad.NOT_CONFIRMED);
        assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(8));
      }
    }
  }

  @Test
  void unusableFilesAndValuesAreRefusedBeforeAnyConnection() throws Exception {
    Path root = root(BOTH);
    Node node = node(BOTH);
    byte[] good = policies.signed(2);
    byte[] bad =
        policies.withBadSignature(
            policies.bytes(2, 0, BOTH, TestPolicies.SIG_SETS), TestPolicies.ED25519);

    assertThat(load(bad, root, node.address())).isEqualTo(PolicyLoad.REFUSED);
    assertThat(load(new byte[] {1, 2, 3}, root, node.address())).isEqualTo(PolicyLoad.REFUSED);
    assertThat(load(policies.signed(1), root, node.address())).isEqualTo(PolicyLoad.REFUSED);
    assertThat(load(good, directory.resolve("none"), node.address())).isEqualTo(PolicyLoad.REFUSED);
    assertThat(load(good, root, "127.0.0.1")).isEqualTo(PolicyLoad.REFUSED);
    assertThat(load(good, root, "127.0.0.1:70000")).isEqualTo(PolicyLoad.REFUSED);
    assertThat(load(good, root, node.address(), "--fingerprint", "abcd"))
        .isEqualTo(PolicyLoad.REFUSED);
    assertThat(node.connections.get()).isZero();
  }

  @Test
  void aCallWithoutAllItsOptionsIsAWrongCall() {
    assertThat(run("load", "--policy", "p", "--root", "r")).isEqualTo(2);
    assertThat(run("load", "--policy", "p", "--root", "r", "--node", "h:1", "--keys", "k"))
        .isEqualTo(2);
    assertThat(text(err)).contains("PolicyTool load").contains("4  the node holds");
  }

  @Test
  void aMachineInTheMiddleCannotConfirmWhatTheNodeNeverGot() throws Exception {
    Path root = root(BOTH);
    Node node = node(BOTH);
    byte[] next = policies.signed(2, H2_FIRST);

    int code = load(next, root, inTheMiddle(node, next), "--fingerprint", node.fingerprint());

    assertThat(code).as(text(err)).isEqualTo(PolicyLoad.NOT_CONFIRMED);
    assertThat(text(out)).isEmpty();
    assertThat(text(err)).contains("may have been delivered");
    node.awaitIdle();
    assertThat(node.offered.get()).isZero();
    assertThat(node.service.current().epoch()).isEqualTo(1);
  }

  @Test
  void aMachineInTheMiddleCannotClaimAHigherEpochForTheNode() throws Exception {
    Path root = root(BOTH);
    Node node = node(BOTH);
    byte[] higher = policies.signed(3, H2_FIRST);

    int code =
        load(
            policies.signed(2, H2_FIRST),
            root,
            inTheMiddle(node, higher),
            "--fingerprint",
            node.fingerprint());

    assertThat(code).as(text(err)).isEqualTo(PolicyLoad.NOT_CONFIRMED);
  }

  @Test
  void withoutAFingerprintTheOutputSaysThatTheAnswerIsNotAuthenticated() throws Exception {
    Path root = root(BOTH);
    Node node = node(BOTH);
    byte[] next = policies.signed(2, H2_FIRST);

    int code = load(next, root, inTheMiddle(node, next));

    assertThat(code).as(text(err)).isZero();
    assertThat(text(out)).contains("not authenticated");
  }

  @Test
  void anotherNodeAtTheConfirmationIsNotBelieved() throws Exception {
    Path root = root(BOTH);
    Node node = node(BOTH);
    Node other = node(BOTH);
    byte[] next = policies.signed(2, H2_FIRST);
    other.service.accept(next);
    AtomicInteger count = new AtomicInteger();
    Listener front =
        new Listener(
            (socket, listening) -> forward(socket, count.incrementAndGet() == 1 ? node : other));
    open.add(front);

    int code = load(next, root, front.address(), "--fingerprint", node.fingerprint());

    // not 6: the policy has gone to the node of the fingerprint before
    assertThat(code).as(text(err)).isEqualTo(PolicyLoad.NOT_CONFIRMED);
    assertThat(text(err))
        .contains(other.fingerprint())
        .contains("may have been delivered")
        .doesNotContain("was not sent");
  }

  @Test
  void aProofAnsweredByAnotherNodeIsNotBelieved() throws Exception {
    Path root = root(H1_ONLY);
    Node node = node(H1_ONLY);
    Node other = node(H1_ONLY);
    byte[] next = policies.signed(2, H2_ONLY);
    other.service.accept(next);
    AtomicInteger count = new AtomicInteger();
    Listener front =
        new Listener(
            (socket, listening) -> forward(socket, count.incrementAndGet() <= 3 ? node : other));
    open.add(front);
    int code = load(next, root, front.address(), "--fingerprint", node.fingerprint());
    assertThat(code).as(text(err)).isEqualTo(PolicyLoad.NOT_CONFIRMED);
    assertThat(text(err)).contains(other.fingerprint());
  }

  @Test
  void anOfferReplacedInAGenuineHandshakeDoesNotCountAsHeld() throws Exception {
    Path root = root(BOTH);
    Node node = node(BOTH);
    node.service.accept(policies.signed(2, BOTH));
    byte[] next = policies.signed(3, H2_FIRST);
    Listener front =
        new Listener(
            (client, listening) -> {
              try (Socket real = new Socket("127.0.0.1", node.port())) {
                Listener.daemon(
                    () -> {
                      try {
                        DataInputStream in = new DataInputStream(real.getInputStream());
                        while (true) {
                          byte[] frame = readFrame(in);
                          if (frame[0] == FrameTypeV24.POLICY_OFFER) {
                            frame =
                                HandshakeCodecV24.frame(
                                    FrameTypeV24.POLICY_OFFER,
                                    HandshakeCodecV24.encodePolicyOffer(next));
                          }
                          client.getOutputStream().write(frame);
                        }
                      } catch (IOException e) {
                        // closed
                      }
                    });
                DataInputStream in = new DataInputStream(client.getInputStream());
                while (true) {
                  byte[] frame = readFrame(in);
                  if (frame[0] != FrameTypeV24.POLICY_OFFER) {
                    real.getOutputStream().write(frame);
                  }
                }
              } catch (IOException e) {
                // closed
              }
            });
    open.add(front);
    int code = load(next, root, front.address(), "--fingerprint", node.fingerprint());
    assertThat(code).as(text(out) + text(err)).isEqualTo(PolicyLoad.NOT_CONFIRMED);
    assertThat(node.service.current().epoch()).isEqualTo(2);
  }

  @Test
  void anOfferReplacedBeforeTheSecondProofDoesNotCountAsHeld() throws Exception {
    Path root = root(H1_ONLY);
    Node node = node(H1_ONLY);
    node.service.accept(policies.signed(2, H2_ONLY));
    byte[] next = policies.signed(3, H2_ONLY);
    Listener front =
        new Listener(
            (client, listening) -> {
              try (Socket real = new Socket("127.0.0.1", node.port())) {
                Listener.daemon(
                    () -> {
                      try {
                        DataInputStream in = new DataInputStream(real.getInputStream());
                        while (true) {
                          byte[] frame = readFrame(in);
                          if (frame[0] == FrameTypeV24.POLICY_OFFER) {
                            frame =
                                HandshakeCodecV24.frame(
                                    FrameTypeV24.POLICY_OFFER,
                                    HandshakeCodecV24.encodePolicyOffer(next));
                          }
                          if (frame[0] == FrameTypeV24.ALERT) {
                            frame =
                                HandshakeCodecV24.frame(
                                    FrameTypeV24.ALERT,
                                    HandshakeCodecV24.encodeAlert(
                                        HandshakeCodecV24.ALERT_NO_COMMON_SUITE, next));
                          }
                          client.getOutputStream().write(frame);
                        }
                      } catch (IOException e) {
                        // closed
                      }
                    });
                DataInputStream in = new DataInputStream(client.getInputStream());
                while (true) {
                  byte[] frame = readFrame(in);
                  if (frame[0] != FrameTypeV24.POLICY_OFFER) {
                    real.getOutputStream().write(frame);
                  }
                }
              } catch (IOException e) {
                // closed
              }
            });
    open.add(front);
    int code = load(next, root, front.address(), "--fingerprint", node.fingerprint());
    assertThat(code).as(text(out) + text(err)).isEqualTo(PolicyLoad.NOT_CONFIRMED);
    assertThat(node.service.current().epoch()).isEqualTo(2);
  }

  @Test
  void theNodeOfTheFingerprintWithAHigherOrAnotherPolicySaysSo() throws Exception {
    Path root = root(BOTH);
    Node node = node(BOTH);
    node.service.accept(policies.signed(3, H2_FIRST));

    assertThat(load(policies.signed(2), root, node.address(), "--fingerprint", node.fingerprint()))
        .isEqualTo(PolicyLoad.HIGHER_EPOCH);
    assertThat(
            load(
                policies.signed(3, BOTH),
                root,
                node.address(),
                "--fingerprint",
                node.fingerprint()))
        .isEqualTo(PolicyLoad.SAME_EPOCH_OTHER_POLICY);
    assertThat(text(err)).doesNotContain("not authenticated");
  }

  @Test
  void anUnexpectedErrorAfterTheDeliveryIsNotReportedAsNothingSent() throws Exception {
    Path root = root(BOTH);
    Node node = node(BOTH);
    Clock broken =
        new Clock() {
          @Override
          public ZoneId getZone() {
            return ZoneOffset.UTC;
          }

          @Override
          public Clock withZone(ZoneId zone) {
            return this;
          }

          @Override
          public Instant instant() {
            throw new IllegalStateException("broken");
          }
        };
    Path file = directory.resolve("policy.bin");
    Files.write(file, policies.signed(2, H2_FIRST));

    int code =
        PolicyTool.run(
            new String[] {
              "load",
              "--policy",
              file.toString(),
              "--root",
              root.toString(),
              "--node",
              node.address()
            },
            registry,
            stream(out),
            stream(err),
            broken);

    assertThat(code).as(text(err)).isEqualTo(PolicyLoad.NOT_CONFIRMED);
    assertThat(text(err)).contains("may have been delivered");
  }

  @Test
  void aPolicyBelowTheMinimumEpochOfTheRootIsRefused() throws Exception {
    Path root = root(BOTH);
    Files.writeString(
        root, Files.readString(root).replace("\"minPolicyEpoch\":1", "\"minPolicyEpoch\":3"));
    Node node = node(BOTH);

    int code = load(policies.signed(2), root, node.address());

    assertThat(code).as(text(err)).isEqualTo(PolicyLoad.REFUSED);
    assertThat(text(err)).contains("minPolicyEpoch");
    assertThat(node.connections.get()).isZero();
  }

  @Test
  void aPolicyWithoutAUsableLinkSuiteIsRefused() throws Exception {
    Path root = root(BOTH);
    Node node = node(BOTH);
    byte[] none = policies.signed(2, rules(SuiteState.FORBIDDEN, SuiteState.FORBIDDEN));

    int code = load(none, root, node.address());

    assertThat(code).as(text(err)).isEqualTo(PolicyLoad.REFUSED);
    assertThat(text(err)).contains("no link suite");
    assertThat(node.connections.get()).isZero();
  }

  @Test
  void onlyAnIpAddressIsTakenAsTheNode() throws Exception {
    Path root = root(BOTH);
    byte[] next = policies.signed(2);

    for (String name : List.of("localhost:1", "node.example.org:1", "[cafe::zz]:1", "1:2:1")) {
      assertThat(load(next, root, name)).as(name).isEqualTo(PolicyLoad.REFUSED);
      assertThat(text(err)).contains("IP address");
    }
  }

  private int load(byte[] policy, Path root, String address, Object... more) throws IOException {
    Path file = directory.resolve("policy.bin");
    Files.write(file, policy);
    out.reset();
    err.reset();
    List<Object> args =
        new ArrayList<>(List.of("--policy", file, "--root", root, "--node", address));
    args.addAll(Arrays.asList(more));
    var options =
        OperatorInput.options(
            concat("load", args.stream().map(Object::toString).toArray(String[]::new)),
            java.util.Set.of());
    try {
      return PolicyLoad.run(
          options.orElseThrow(), registry, stream(out), stream(err), Clock.systemUTC(), QUICK);
    } catch (PolicyToolFiles.Failure e) {
      stream(err).println("error: " + e.getMessage());
      return PolicyLoad.REFUSED;
    }
  }

  private static String[] concat(String first, String[] rest) {
    String[] all = new String[rest.length + 1];
    all[0] = first;
    System.arraycopy(rest, 0, all, 1, rest.length);
    return all;
  }

  private int run(String... args) {
    return PolicyTool.run(args, registry, stream(out), stream(err), Clock.systemUTC());
  }

  private static PrintStream stream(ByteArrayOutputStream bytes) {
    return new PrintStream(bytes, true, StandardCharsets.UTF_8);
  }

  private static String text(ByteArrayOutputStream bytes) {
    return bytes.toString(StandardCharsets.UTF_8);
  }

  private Path root(List<SuiteRule> baseline) throws IOException {
    List<String> keys =
        policies.root.encodedPublicKeys().stream()
            .map(key -> "\"" + Base64.getEncoder().encodeToString(key) + "\"")
            .toList();
    Path file = directory.resolve("root.json");
    Files.writeString(
        file,
        "{\"format\":\"redpanda-policy-root\",\"version\":1,\"rootProfile\":"
            + policies.root.profileId()
            + ",\"minPolicyEpoch\":1,\"publicKeys\":["
            + String.join(",", keys)
            + "],\"signedBaseline\":\""
            + Base64.getEncoder().encodeToString(policies.signed(1, baseline))
            + "\"}");
    return file;
  }

  private Node node(List<SuiteRule> baseline) throws IOException {
    Node node = new Node(baseline);
    open.add(node);
    return node;
  }

  /** Answers every connection with the given bytes and keeps it open. */
  private String rawNode(byte[] answer) throws IOException {
    Listener listener =
        new Listener(
            (socket, listening) -> {
              try {
                socket.getOutputStream().write(answer);
                socket.getInputStream().readAllBytes();
              } catch (IOException e) {
                // the tool is gone
              }
            });
    open.add(listener);
    return listener.address();
  }

  /**
   * Passes the first connection on to the node without the {@code PolicyOffer} of the tool and
   * answers every further one itself with an {@code Alert} that carries {@code claimed}.
   */
  private String inTheMiddle(Node node, byte[] claimed) throws IOException {
    AtomicInteger count = new AtomicInteger();
    Listener listener =
        new Listener(
            (socket, listening) -> {
              if (count.incrementAndGet() == 1) {
                forward(socket, node);
                return;
              }
              try {
                readFrame(new DataInputStream(socket.getInputStream()));
                socket
                    .getOutputStream()
                    .write(
                        HandshakeCodecV24.frame(
                            FrameTypeV24.ALERT,
                            HandshakeCodecV24.encodeAlert(
                                HandshakeCodecV24.ALERT_NO_COMMON_SUITE, claimed)));
                socket.getInputStream().readAllBytes();
              } catch (IOException e) {
                // the tool is gone
              }
            });
    open.add(listener);
    return listener.address();
  }

  /** Passes a connection on to the node, all but a {@code PolicyOffer} of the client. */
  private static void forward(Socket client, Node node) {
    try (Socket real = new Socket("127.0.0.1", node.port())) {
      Listener.daemon(
          () -> {
            try {
              real.getInputStream().transferTo(client.getOutputStream());
            } catch (IOException e) {
              // one of the two is closed
            }
          });
      DataInputStream in = new DataInputStream(client.getInputStream());
      while (true) {
        byte[] frame = readFrame(in);
        if (frame[0] != FrameTypeV24.POLICY_OFFER) {
          real.getOutputStream().write(frame);
        }
      }
    } catch (IOException e) {
      // the tool is gone
    }
  }

  /** One frame as it is on the wire: type, length, body. */
  private static byte[] readFrame(DataInputStream in) throws IOException {
    byte type = in.readByte();
    int length = in.readInt();
    return ByteBuffer.allocate(5 + length)
        .put(type)
        .putInt(length)
        .put(in.readNBytes(length))
        .array();
  }

  private static final class Listener implements AutoCloseable {
    private final ServerSocket server;
    private final List<Socket> sockets = new CopyOnWriteArrayList<>();
    final AtomicInteger connections = new AtomicInteger();
    final AtomicInteger busy = new AtomicInteger();

    Listener(BiConsumer<Socket, Listener> serve) throws IOException {
      server = new ServerSocket(0, 50, InetAddress.getByName("127.0.0.1"));
      daemon(
          () -> {
            try {
              while (true) {
                Socket socket = server.accept();
                sockets.add(socket);
                connections.incrementAndGet();
                busy.incrementAndGet();
                daemon(
                    () -> {
                      try (socket) {
                        serve.accept(socket, this);
                      } catch (IOException e) {
                        // closing failed
                      } finally {
                        busy.decrementAndGet();
                      }
                    });
              }
            } catch (IOException e) {
              // closed at the end of the test
            }
          });
    }

    String address() {
      return "127.0.0.1:" + server.getLocalPort();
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

  /** The accepting side of a node with a policy of its own. */
  private final class Node implements AutoCloseable {
    final MemoryPolicyStore store = new MemoryPolicyStore();
    final PolicyService service;
    final AtomicInteger offered = new AtomicInteger();
    private final TestSpeakers.Node identity = speakers.node();
    private final Listener listener;
    final AtomicInteger connections;

    Node(List<SuiteRule> baseline) throws IOException {
      service =
          new PolicyService(registry, policies.trusted(1, policies.signed(1, baseline)), store);
      listener = new Listener((socket, ignored) -> serve(socket));
      connections = listener.connections;
    }

    String address() {
      return listener.address();
    }

    int port() {
      return listener.server.getLocalPort();
    }

    String fingerprint() {
      return HexFormat.of().formatHex(identity.speaker().fingerprint().bytes());
    }

    /** Until every connection has been dealt with. */
    void awaitIdle() throws InterruptedException {
      long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
      while (listener.busy.get() > 0 && System.nanoTime() < deadline) {
        Thread.sleep(10);
      }
      assertThat(listener.busy.get()).isZero();
    }

    private void serve(Socket socket) {
      HandshakeV24.Policies own =
          new HandshakeV24.Policies() {
            @Override
            public HandshakeV24.Held current() {
              var current = service.current();
              return new HandshakeV24.Held(current, current::signedPolicy);
            }

            @Override
            public PolicyResult accept(byte[] signedPolicy) {
              offered.incrementAndGet();
              return service.accept(signedPolicy);
            }
          };
      BundleVerifier bundles = speakers.verifier();
      HandshakeV24 handshake =
          HandshakeV24.acceptor(
              new HandshakeV24.Environment(
                  registry, own, bundles, () -> SecureRandoms.randomBytes(32)),
              identity.speaker());
      try {
        InputStream in = socket.getInputStream();
        OutputStream wire = socket.getOutputStream();
        FrameReaderV24 reader = new FrameReaderV24();
        byte[] buffer = new byte[4096];
        while (handshake.established().isEmpty()) {
          var frame = reader.next(handshake::accepts, handshake::minimumLength);
          if (frame.isEmpty()) {
            int read = in.read(buffer);
            if (read < 0) {
              return;
            }
            reader.feed(Arrays.copyOf(buffer, read));
            continue;
          }
          for (byte[] send : handshake.receive(frame.get())) {
            wire.write(send);
          }
        }
        in.readAllBytes();
      } catch (IOException | HandshakeRejectedV24 e) {
        // the connection ends
      } finally {
        handshake.abort();
      }
    }

    @Override
    public void close() throws IOException {
      listener.close();
    }
  }
}
