package im.redpanda.transport;

import static im.redpanda.transport.LinkTestNodes.await;
import static im.redpanda.transport.v24.FrameTypeV24.ALERT;
import static im.redpanda.transport.v24.FrameTypeV24.CLIENT_HELLO;
import static im.redpanda.transport.v24.FrameTypeV24.POLICY_OFFER;
import static im.redpanda.transport.v24.FrameTypeV24.SERVER_HELLO;
import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import im.redpanda.core.TestNodePolicies;
import im.redpanda.crypto.SuiteId;
import im.redpanda.crypto.identity.TestSpeakers;
import im.redpanda.crypto.policy.MemoryPolicyStore;
import im.redpanda.crypto.policy.PolicyService;
import im.redpanda.crypto.policy.SuiteRule;
import im.redpanda.crypto.policy.SuiteState;
import im.redpanda.crypto.policy.TestPolicies;
import im.redpanda.crypto.policy.TestRoots;
import im.redpanda.crypto.proto.ClientHello;
import im.redpanda.crypto.proto.ServerHello;
import im.redpanda.identity.NodeId;
import im.redpanda.transport.LinkTestNodes.Logged;
import im.redpanda.transport.LinkTestNodes.Node;
import im.redpanda.transport.LinkTestNodes.Settings24;
import im.redpanda.transport.v24.HandshakeCodecV24;
import im.redpanda.transport.v24.HandshakeV24;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.logging.log4j.Level;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * Retry, {@code PolicyOffer} and {@code Alert} between two nodes, each with its own policy, over a
 * relay that sees and changes their frames.
 */
class LinksV24PolicyTest {

  private static final List<SuiteRule> H1_FIRST = rules(SuiteState.PREFERRED, SuiteState.ACTIVE);
  private static final List<SuiteRule> H2_FIRST = rules(SuiteState.ACTIVE, SuiteState.PREFERRED);
  private static final List<SuiteRule> H1_ONLY = rules(SuiteState.PREFERRED, SuiteState.FORBIDDEN);
  private static final List<SuiteRule> H2_ONLY = rules(SuiteState.FORBIDDEN, SuiteState.PREFERRED);

  private final LinkTestNodes nodes = new LinkTestNodes();
  private final TestPolicies policies = new TestPolicies(TestRoots.TESTNET);
  private Relay relay;

  @AfterEach
  void tearDown() {
    if (relay != null) {
      relay.close();
    }
    nodes.close();
  }

  private static List<SuiteRule> rules(SuiteState h1, SuiteState h2) {
    return List.of(
        TestPolicies.rule(TestPolicies.L_H1, h1),
        TestPolicies.rule(TestPolicies.L_H2, h2),
        TestPolicies.rule(TestPolicies.O_C1, SuiteState.PREFERRED),
        TestPolicies.rule(TestPolicies.E_C1, SuiteState.PREFERRED));
  }

  /** A node as it is wired, with its own policy. */
  private final class Side {
    final MemoryPolicyStore store = new MemoryPolicyStore();
    final PolicyService service;
    final Node node;

    Side(long epoch, List<SuiteRule> rules) {
      service =
          new PolicyService(
              TestPolicies.SUITES, policies.trusted(1, policies.signed(epoch, rules)), store);
      Settings24 settings = new Settings24();
      // the nodes judge bundles by the time of day
      nodes.speakers.now = System.currentTimeMillis() / 1000;
      TestSpeakers.Node own = nodes.speakers.node();
      settings.production =
          context -> {
            context.setSuiteRegistry(nodes.speakers.linkRegistry());
            context.setNodePolicy(TestNodePolicies.of(service));
            context.setOwnIdentity(own.identity());
          };
      settings.manualClock = true;
      node = nodes.node(settings);
      // past the time after a start, in which a refused dial is not counted
      nodes.advance(PolicyExchangeV24.GRACE);
    }
  }

  private Peer dial(Side from, int port) {
    Peer peer = new Peer("127.0.0.1", port);
    from.node.context.getPeerList().add(peer);
    from.node.redial(peer);
    return peer;
  }

  private static void awaitConnected(Side from, Peer peer) {
    LinkV24 link = from.node.awaitDialed(peer);
    await(link::isEstablished);
  }

  private static void awaitFailed(Side from, Side to, Peer peer) {
    await(
        () ->
            !peer.isConnecting
                && peer.linkV24 == null
                && from.node.links.links().isEmpty()
                && to.node.links.links().isEmpty());
  }

  private void relayTo(Side to) {
    relay = new Relay(to.node.port);
  }

  @Test
  void differentPreferencesConnectByARetry() {
    Side from = new Side(1, H1_FIRST);
    Side to = new Side(1, H2_FIRST);
    relayTo(to);

    awaitConnected(from, dial(from, relay.port()));

    assertThat(serverHellos()).extracting(ServerHello::getRetry).containsExactly(true, false);
    assertThat(serverHellos().get(1).getSelectedSuite()).isEqualTo(0x0112);
  }

  @Test
  void aForbiddenSuiteIsNeverSelected() {
    Side from = new Side(1, H1_FIRST);
    Side to = new Side(1, H2_ONLY);
    relayTo(to);

    awaitConnected(from, dial(from, relay.port()));

    assertThat(serverHellos()).extracting(ServerHello::getSelectedSuite).containsOnly(0x0112);
  }

  @Test
  void aSuiteRemovedInTransitIsNoticedAndTheNextDialConnects() {
    Side from = new Side(1, H1_FIRST);
    Side to = new Side(1, H2_FIRST);
    relayTo(to);
    relay.change =
        (toAcceptor, frame, back) ->
            frame[0] == CLIENT_HELLO
                ? rewrite(
                    frame,
                    body -> clientHello(body).clearSuites().addSuites(0x0111).build().toByteArray())
                : frame;
    try (Logged logged = new Logged(Level.DEBUG, LinkV24.class);
        Logged warnings = new Logged(Level.WARN, LinksV24.class)) {
      Peer peer = dial(from, relay.port());
      awaitFailed(from, to, peer);
      assertThat(logged.messages).anyMatch(line -> line.endsWith("closed: RECORD_FAILED"));
      // a failure other than the missing suite says nothing about suites
      assertThat(warnings.messages).isEmpty();

      relay.pass();
      from.node.redial(peer);
      awaitConnected(from, peer);
    }
  }

  @Test
  void anInjectedRetryIsNoticedByTheTranscript() {
    Side from = new Side(1, H1_FIRST);
    Side to = new Side(1, H1_FIRST);
    relayTo(to);
    ServerHello retry =
        ServerHello.newBuilder()
            .setRetry(true)
            .setSelectedSuite(0x0112)
            .addSuites(0x0112)
            .addSuites(0x0111)
            .setPolicyEpoch(1)
            .setNonce(ByteString.copyFrom(new byte[32]))
            .build();
    int[] hellos = {0};
    relay.change =
        (toAcceptor, frame, back) -> {
          if (frame[0] == CLIENT_HELLO && hellos[0]++ == 0) {
            back.write(HandshakeCodecV24.frame(SERVER_HELLO, retry.toByteArray()));
            return new byte[0];
          }
          if (frame[0] == CLIENT_HELLO) {
            // the node gets the second hello as a first one
            return rewrite(
                frame,
                body -> clientHello(body).clearSuites().addSuites(0x0112).build().toByteArray());
          }
          if (frame[0] == SERVER_HELLO) {
            return rewrite(
                frame,
                body ->
                    serverHello(body)
                        .clearSuites()
                        .addAllSuites(retry.getSuitesList())
                        .build()
                        .toByteArray());
          }
          return frame;
        };
    try (Logged logged = new Logged(Level.DEBUG, LinkV24.class)) {
      Peer peer = dial(from, relay.port());
      awaitFailed(from, to, peer);
      assertThat(hellos[0]).isEqualTo(2);
      assertThat(logged.messages).anyMatch(line -> line.endsWith("closed: RECORD_FAILED"));

      relay.pass();
      from.node.redial(peer);
      awaitConnected(from, peer);
    }
  }

  @Test
  void anInjectedAlertChangesNothingAndTheNextDialConnects() {
    Side from = new Side(1, H1_FIRST);
    Side to = new Side(1, H1_FIRST);
    relayTo(to);
    byte[] newer = policies.bytes(9, 0, H2_ONLY, TestPolicies.SIG_SETS);
    for (byte[] policy :
        List.of(
            new byte[0],
            new byte[] {1, 2, 3},
            policies.withBadSignature(newer, TestPolicies.ED25519))) {
      relay.change =
          (toAcceptor, frame, back) -> {
            if (frame[0] != CLIENT_HELLO) {
              return frame;
            }
            back.write(HandshakeCodecV24.frame(ALERT, HandshakeCodecV24.encodeAlert(1, policy)));
            return new byte[0];
          };
      Peer peer;
      try (Logged logged = new Logged(Level.DEBUG, LinkV24.class)) {
        peer = dial(from, relay.port());
        await(() -> logged.messages.stream().anyMatch(line -> line.endsWith("NO_COMMON_SUITE")));
        await(() -> !peer.isConnecting && peer.linkV24 == null);
      }
      assertThat(from.service.epoch()).isOne();
      assertThat(from.store.saves).isEmpty();
      assertThat(from.node.context.getPeerList().snapshot()).contains(peer);

      relay.pass();
      from.node.redial(peer);
      awaitConnected(from, peer);
      peer.disconnect("next round");
      from.node.context.getPeerList().removeExact(peer);
      await(() -> from.node.links.links().isEmpty() && to.node.links.links().isEmpty());
    }
  }

  @Test
  void aNodeTwoEpochsBehindCatchesUpByAPolicyOffer() {
    for (boolean dialerBehind : new boolean[] {true, false}) {
      Side from = new Side(dialerBehind ? 1 : 3, H1_FIRST);
      Side to = new Side(dialerBehind ? 3 : 1, H1_FIRST);
      if (relay != null) {
        relay.close();
      }
      relayTo(to);

      awaitConnected(from, dial(from, relay.port()));

      assertThat(from.service.epoch()).isEqualTo(3);
      assertThat(to.service.epoch()).isEqualTo(3);
      assertThat(relay.toDialer(POLICY_OFFER)).hasSize(dialerBehind ? 1 : 0);
      assertThat(relay.toAcceptor(POLICY_OFFER)).hasSize(dialerBehind ? 0 : 1);
    }
  }

  @Test
  void aNodeTwoEpochsBehindCatchesUpByAnAlert() {
    for (boolean dialerBehind : new boolean[] {true, false}) {
      // no suite in common: the newer policy forbids what the older one uses
      Side from = new Side(dialerBehind ? 1 : 3, H1_ONLY);
      Side to = new Side(dialerBehind ? 3 : 1, H2_ONLY);
      if (relay != null) {
        relay.close();
      }
      relayTo(to);

      Peer peer = dial(from, relay.port());
      awaitFailed(from, to, peer);
      await(() -> from.service.epoch() == 3 && to.service.epoch() == 3);
      assertThat(relay.toDialer(ALERT)).hasSize(1);
      assertThat(relay.toAcceptor(POLICY_OFFER)).hasSize(dialerBehind ? 0 : 1);

      from.node.redial(peer);
      awaitConnected(from, peer);
    }
  }

  /** A dial to a node that is known, with four failures in a row behind it. */
  private Peer dialAfterFourFailures(
      Side from, int port, NodeId id, im.redpanda.routing.graph.Node known) {
    known.addConnectionPoint("127.0.0.1", port);
    for (int i = 0; i < 4; i++) {
      known.incrRetry("127.0.0.1", port);
    }
    Peer peer = new Peer("127.0.0.1", port);
    peer.setNodeId(id);
    peer.retries = 4;
    from.node.context.getPeerList().add(peer);
    from.node.redial(peer);
    return peer;
  }

  @Test
  void aDialThatBroughtANewerPolicyIsNotCountedAsFailed() {
    Side from = new Side(1, H1_ONLY);
    Side to = new Side(3, H2_ONLY);
    NodeId id = new NodeId();
    var known = new im.redpanda.routing.graph.Node(from.node.context, id);

    Peer peer = dialAfterFourFailures(from, to.node.port, id, known);
    awaitFailed(from, to, peer);

    assertThat(from.service.epoch()).isEqualTo(3);
    assertThat(peer.retries).isEqualTo(4);
    assertThat(known.incrRetry("127.0.0.1", to.node.port)).isEqualTo(5);
  }

  @Test
  void aPolicyThatAnotherConnectionAppliedSparesTheDialToo() {
    Side from = new Side(1, H1_ONLY);
    Side to = new Side(3, H2_ONLY);
    NodeId id = new NodeId();
    var known = new im.redpanda.routing.graph.Node(from.node.context, id);
    relayTo(to);
    // the same policy gets there first, after the handshake of this dial has begun
    relay.change =
        (toAcceptor, frame, back) -> {
          if (frame[0] == ALERT) {
            from.service.accept(to.service.signedPolicy());
          }
          return frame;
        };
    try (Logged warnings = new Logged(Level.WARN, LinksV24.class)) {
      Peer peer = dialAfterFourFailures(from, relay.port(), id, known);
      awaitFailed(from, to, peer);

      assertThat(from.service.epoch()).isEqualTo(3);
      assertThat(peer.retries).isEqualTo(4);
      assertThat(known.incrRetry("127.0.0.1", relay.port())).isEqualTo(5);
      assertThat(warnings.messages).isEmpty();
    }
  }

  @Test
  void theAttemptOfADialIsTakenBackOnceAndOnlyWhereItWasCounted() {
    Side from = new Side(1, H1_FIRST);
    Side to = new Side(3, H1_FIRST);
    NodeId id = new NodeId();
    var known = new im.redpanda.routing.graph.Node(from.node.context, id);
    known.addConnectionPoint("127.0.0.2", 1);
    known.incrRetry("127.0.0.2", 1);
    known.incrRetry("127.0.0.2", 1);
    relayTo(to);
    // the offer arrives and further frames of the handshake follow before it fails
    int[] afterTheOffer = {0};
    boolean[] offered = {false};
    relay.change =
        (toAcceptor, frame, back) -> {
          if (toAcceptor) {
            return frame;
          }
          if (frame[0] == POLICY_OFFER) {
            offered[0] = true;
          } else if (offered[0] && ++afterTheOffer[0] == 3) {
            frame[frame.length - 1] ^= 1;
          }
          return frame;
        };
    Peer peer = dialAfterFourFailures(from, relay.port(), id, known);
    awaitFailed(from, to, peer);

    assertThat(afterTheOffer[0]).isGreaterThanOrEqualTo(3);
    assertThat(from.service.epoch()).isEqualTo(3);
    assertThat(peer.retries).isEqualTo(4);
    assertThat(known.incrRetry("127.0.0.1", relay.port())).isEqualTo(5);
    assertThat(known.incrRetry("127.0.0.2", 1)).isEqualTo(3);
  }

  @Test
  void aDialWithTwoReasonsNotToCountIsTakenBackOnce() {
    Side from = new Side(1, H1_FIRST);
    Side to = new Side(1, H1_FIRST);
    awaitConnected(from, dial(from, to.node.port));
    // the next handshake brings a newer policy and then finds the node linked already
    to.service.accept(policies.signed(3, H1_FIRST));
    NodeId id = new NodeId();
    var known = new im.redpanda.routing.graph.Node(from.node.context, id);
    relayTo(to);

    Peer peer = dialAfterFourFailures(from, relay.port(), id, known);
    await(() -> !peer.isConnecting && peer.linkV24 == null && from.node.links.links().size() == 1);

    assertThat(from.service.epoch()).isEqualTo(3);
    assertThat(peer.retries).isEqualTo(4);
    assertThat(known.incrRetry("127.0.0.1", relay.port())).isEqualTo(5);
  }

  @Test
  void aDialThatOnlySentTheOwnPolicyCounts() {
    Side from = new Side(3, H1_ONLY);
    Side to = new Side(1, H2_ONLY);
    NodeId id = new NodeId();
    var known = new im.redpanda.routing.graph.Node(from.node.context, id);

    Peer peer = dialAfterFourFailures(from, to.node.port, id, known);
    awaitFailed(from, to, peer);

    assertThat(to.service.epoch()).isEqualTo(3);
    assertThat(peer.retries).isEqualTo(5);
    assertThat(known.incrRetry("127.0.0.1", to.node.port)).isEqualTo(6);
  }

  @Test
  void anAttemptTakenBackNeverGoesBelowZero() {
    Side from = new Side(1, H1_FIRST);
    NodeId id = new NodeId();
    var known = new im.redpanda.routing.graph.Node(from.node.context, id);
    known.addConnectionPoint("127.0.0.1", 1);
    Peer peer = new Peer("127.0.0.1", 1);
    peer.setNodeId(id);

    OutboundHandler.takeBackDialAttempt(from.node.context, peer);

    assertThat(peer.retries).isZero();
    assertThat(known.incrRetry("127.0.0.1", 1)).isOne();
  }

  @Test
  void aPairWithoutACommonSuiteIsWarnedAboutOnceAMinute() {
    // nodes with a fixed policy and the clock of the test, unlike those of a Side
    Settings24 other = new Settings24();
    other.suites = new SuiteId[] {LinkTestNodes.L_H2};
    Node to = nodes.node(other);
    Node from = nodes.node();
    try (Logged warnings = new Logged(Level.WARN, LinksV24.class)) {
      Peer peer = new Peer("127.0.0.1", to.port);
      from.context.getPeerList().add(peer);
      Runnable dialAndFail =
          () -> {
            from.redial(peer);
            await(
                () ->
                    !peer.isConnecting
                        && peer.linkV24 == null
                        && from.links.links().isEmpty()
                        && to.links.links().isEmpty());
          };

      dialAndFail.run();
      dialAndFail.run();
      assertThat(warnings.messages).singleElement().asString().contains("no suite in common");

      nodes.advance(Duration.ofSeconds(61));
      dialAndFail.run();
      assertThat(warnings.messages).hasSize(2);
    }
  }

  @Test
  void aNodeThatCatchesUpIsNotWarnedAbout() {
    Side from = new Side(1, H1_ONLY);
    Side to = new Side(3, H2_ONLY);
    try (Logged warnings = new Logged(Level.WARN, LinksV24.class)) {
      awaitFailed(from, to, dial(from, to.node.port));

      assertThat(warnings.messages).isEmpty();
    }
  }

  @Test
  void thePolicyHeldByAHandshakeKeepsItsBytes() {
    Side side = new Side(1, H1_FIRST);
    HandshakeV24.Held held = LinksV24.policiesOf(side.node.context.getNodePolicy()).current();
    byte[] atTheStart = side.service.signedPolicy();

    side.service.accept(policies.signed(2, H1_FIRST));

    assertThat(held.view().epoch()).isOne();
    assertThat(held.signedPolicy().get()).isEqualTo(atTheStart);
  }

  private List<ServerHello> serverHellos() {
    return relay.toDialer(SERVER_HELLO).stream()
        .map(frame -> serverHello(body(frame)).build())
        .toList();
  }

  private static byte[] body(byte[] frame) {
    return Arrays.copyOfRange(frame, 5, frame.length);
  }

  private static byte[] rewrite(byte[] frame, java.util.function.UnaryOperator<byte[]> change) {
    return HandshakeCodecV24.frame(frame[0], change.apply(body(frame)));
  }

  private static ClientHello.Builder clientHello(byte[] body) {
    try {
      return ClientHello.parseFrom(body).toBuilder();
    } catch (InvalidProtocolBufferException e) {
      throw new IllegalStateException(e);
    }
  }

  private static ServerHello.Builder serverHello(byte[] body) {
    try {
      return ServerHello.parseFrom(body).toBuilder();
    } catch (InvalidProtocolBufferException e) {
      throw new IllegalStateException(e);
    }
  }

  /** Forwards every connection to a node, frame by frame. */
  static final class Relay implements AutoCloseable {

    /** What goes on instead of a frame; {@code back} writes to where the frame came from. */
    interface Change {
      byte[] apply(boolean toAcceptor, byte[] frame, OutputStream back) throws IOException;
    }

    private static final Change NONE = (toAcceptor, frame, back) -> frame;

    volatile Change change = NONE;
    private final List<byte[]> seenByDialer = new CopyOnWriteArrayList<>();
    private final List<byte[]> seenByAcceptor = new CopyOnWriteArrayList<>();
    private final List<Socket> sockets = new CopyOnWriteArrayList<>();
    private final ServerSocket server;

    Relay(int target) {
      try {
        server = new ServerSocket(0, 16, InetAddress.getByName("127.0.0.1"));
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
      start(
          () -> {
            while (true) {
              try {
                Socket dialer = server.accept();
                Socket acceptor = new Socket("127.0.0.1", target);
                sockets.add(dialer);
                sockets.add(acceptor);
                start(() -> pump(dialer, acceptor, true));
                start(() -> pump(acceptor, dialer, false));
              } catch (IOException e) {
                return;
              }
            }
          });
    }

    int port() {
      return server.getLocalPort();
    }

    void pass() {
      change = NONE;
    }

    /** The frames of one type the node behind sent. */
    List<byte[]> toDialer(byte type) {
      return seenByDialer.stream().filter(frame -> frame[0] == type).toList();
    }

    List<byte[]> toAcceptor(byte type) {
      return seenByAcceptor.stream().filter(frame -> frame[0] == type).toList();
    }

    private static void start(Runnable task) {
      Thread thread = new Thread(task, "relay");
      thread.setDaemon(true);
      thread.start();
    }

    private void pump(Socket from, Socket to, boolean toAcceptor) {
      try (from;
          to) {
        DataInputStream in = new DataInputStream(from.getInputStream());
        while (true) {
          byte type = in.readByte();
          byte[] body = new byte[in.readInt()];
          in.readFully(body);
          byte[] frame = HandshakeCodecV24.frame(type, body);
          (toAcceptor ? seenByAcceptor : seenByDialer).add(frame);
          to.getOutputStream().write(change.apply(toAcceptor, frame, from.getOutputStream()));
        }
      } catch (IOException e) {
        // one side has closed: the other one is closed with it
      }
    }

    @Override
    public void close() {
      try {
        server.close();
        for (Socket socket : sockets) {
          socket.close();
        }
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }
  }
}
