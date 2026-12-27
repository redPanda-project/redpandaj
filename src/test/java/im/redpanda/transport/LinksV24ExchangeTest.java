package im.redpanda.transport;

import static im.redpanda.transport.LinkTestNodes.await;
import static im.redpanda.transport.v24.FrameTypeV24.ALERT;
import static im.redpanda.transport.v24.FrameTypeV24.POLICY_OFFER;
import static im.redpanda.transport.v24.FrameTypeV24.SERVER_HELLO;
import static org.assertj.core.api.Assertions.assertThat;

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
import im.redpanda.crypto.proto.ServerHello;
import im.redpanda.crypto.suite.Protocol24Suites;
import im.redpanda.crypto.suite.SuiteRegistry;
import im.redpanda.identity.NodeId;
import im.redpanda.ops.SourceRateLimiter;
import im.redpanda.transport.LinkTestNodes.Node;
import im.redpanda.transport.LinkTestNodes.Settings24;
import im.redpanda.transport.v24.CommandV24;
import im.redpanda.transport.v24.ServiceCodecV24;
import java.io.IOException;
import java.security.GeneralSecurityException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * A new crypto policy over established links: how it spreads and how it is applied. Time is the
 * clock of the test; the timer of the policy exchange is run by hand.
 */
class LinksV24ExchangeTest {

  private static final List<SuiteRule> H1_FIRST = rules(SuiteState.PREFERRED, SuiteState.ACTIVE);
  private static final List<SuiteRule> H2_FIRST = rules(SuiteState.ACTIVE, SuiteState.PREFERRED);
  private static final List<SuiteRule> H2_ONLY = rules(SuiteState.FORBIDDEN, SuiteState.PREFERRED);

  private static final byte ANNOUNCE = CommandV24.POLICY_ANNOUNCE.type();
  private static final byte REQUEST = CommandV24.POLICY_REQUEST.type();
  private static final byte ANSWER = CommandV24.POLICY_ANSWER.type();

  private final LinkTestNodes nodes = new LinkTestNodes();
  private final TestPolicies policies = new TestPolicies(TestRoots.TESTNET);
  private final List<Side> sides = new ArrayList<>();
  private LinksV24PolicyTest.Relay relay;
  private LightClientV24 client;

  @AfterEach
  void tearDown() throws IOException {
    if (client != null) {
      client.close();
    }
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

    Side() {
      this(1, H1_FIRST);
    }

    Side(long epoch, List<SuiteRule> rules) {
      this(epoch, rules, nodes.speakers.linkRegistry(), settings -> {});
    }

    Side(long epoch, List<SuiteRule> rules, SuiteRegistry registry, Consumer<Settings24> change) {
      service =
          new PolicyService(
              TestPolicies.SUITES, policies.trusted(1, policies.signed(epoch, rules)), store);
      Settings24 settings = new Settings24();
      // the nodes judge bundles by the time of day
      nodes.speakers.now = System.currentTimeMillis() / 1000;
      TestSpeakers.Node own = nodes.speakers.node();
      settings.production =
          context -> {
            context.setSuiteRegistry(registry);
            context.setNodePolicy(TestNodePolicies.of(service));
            context.setOwnIdentity(own.identity());
          };
      settings.manualClock = true;
      change.accept(settings);
      node = nodes.node(settings);
      sides.add(this);
    }

    void apply(byte[] signedPolicy) {
      node.context.getNodePolicy().accept(signedPolicy);
    }

    long epoch() {
      return service.epoch();
    }

    Peer dial(int port) {
      Peer peer = new Peer("127.0.0.1", port);
      node.context.getPeerList().add(peer);
      node.redial(peer);
      return peer;
    }

    LinkV24 connect(Peer peer) {
      LinkV24 link = node.awaitDialed(peer);
      await(link::isEstablished);
      return link;
    }

    void tick() {
      node.links.policyExchange().tick(node.links.nanoTime());
    }
  }

  private void advance(long seconds) {
    nodes.advance(Duration.ofSeconds(seconds));
  }

  private void tickAll() {
    sides.forEach(Side::tick);
  }

  private byte[] signed(long epoch, List<SuiteRule> rules) {
    return policies.signed(epoch, rules);
  }

  // ---------------------------------------------------------------------------------------------
  // spreading

  @Test
  void aPolicyReachesANodeWithoutADirectLinkAndTheNextOneTakesTheSameLinks() {
    Side first = new Side();
    Side middle = new Side();
    Side last = new Side();
    LinkV24 one = first.connect(first.dial(middle.node.port));
    LinkV24 two = middle.connect(middle.dial(last.node.port));
    await(() -> middle.node.established().size() == 2 && last.node.established().size() == 1);

    first.apply(signed(2, H1_FIRST));
    await(() -> last.epoch() == 2);
    first.apply(signed(3, H1_FIRST));
    await(() -> last.epoch() == 3);

    assertThat(middle.epoch()).isEqualTo(3);
    assertThat(one.isEstablished()).isTrue();
    assertThat(two.isEstablished()).isTrue();
  }

  @Test
  void aPolicyOfferRemovedInTransitIsAskedForOnTheLink() {
    for (boolean dialerBehind : new boolean[] {true, false}) {
      Side from = new Side(dialerBehind ? 1 : 3, H1_FIRST);
      Side to = new Side(dialerBehind ? 3 : 1, H1_FIRST);
      if (relay != null) {
        relay.close();
      }
      relay = new LinksV24PolicyTest.Relay(to.node.port);
      relay.change = (toAcceptor, frame, back) -> frame[0] == POLICY_OFFER ? new byte[0] : frame;

      from.connect(from.dial(relay.port()));

      await(() -> from.epoch() == 3 && to.epoch() == 3);
    }
  }

  @Test
  void aPolicyThatArrivesDuringAHandshakeIsAnnouncedWhenTheLinkStands() {
    for (boolean atTheDialer : new boolean[] {true, false}) {
      Side from = new Side();
      Side to = new Side();
      if (relay != null) {
        relay.close();
      }
      relay = new LinksV24PolicyTest.Relay(to.node.port);
      Side changing = atTheDialer ? from : to;
      AtomicBoolean done = new AtomicBoolean();
      relay.change =
          (toAcceptor, frame, back) -> {
            // both hellos are through: they name epoch 1
            if (!toAcceptor && frame[0] != SERVER_HELLO && done.compareAndSet(false, true)) {
              changing.apply(signed(2, H1_FIRST));
            }
            return frame;
          };

      from.connect(from.dial(relay.port()));

      await(() -> from.epoch() == 2 && to.epoch() == 2);
    }
  }

  @Test
  void aLightClientIsToldAndGetsTheSamePolicyAgainOnlyAfterAMinuteAndFiveTimes() throws Exception {
    Side side = new Side();
    client = lightClient(side);

    side.apply(signed(2, H1_FIRST));

    assertThat(ServiceCodecV24.decodePolicyAnnounce(client.next(CommandV24.POLICY_ANNOUNCE)))
        .isEqualTo(2);
    for (int delivery = 1; delivery <= 5; delivery++) {
      client.send(CommandV24.POLICY_REQUEST, new byte[0]);
      assertThat(ServiceCodecV24.decodePolicyAnswer(client.next(CommandV24.POLICY_ANSWER)))
          .isEqualTo(side.service.signedPolicy());
      client.send(CommandV24.POLICY_REQUEST, new byte[0]);
      assertThat(client.commandsUntilPong()).isEmpty();
      advance(60);
    }
    client.send(CommandV24.POLICY_REQUEST, new byte[0]);
    assertThat(client.commandsUntilPong()).isEmpty();

    // a higher epoch is delivered at once
    side.apply(signed(3, H1_FIRST));
    client.next(CommandV24.POLICY_ANNOUNCE);
    client.send(CommandV24.POLICY_REQUEST, new byte[0]);
    client.next(CommandV24.POLICY_ANSWER);
  }

  @Test
  void aLightClientCanBringAPolicy() throws Exception {
    Side side = new Side();
    client = lightClient(side);

    announce(2);
    client.next(CommandV24.POLICY_REQUEST);
    answer(signed(2, H1_FIRST));

    await(() -> side.epoch() == 2);
    // the node says that it has it now
    assertThat(client.commandsUntilPong()).containsExactly(ANNOUNCE);
  }

  @Test
  void aFloodOfAnnouncementsCostsOneRequestAndThePause() throws Exception {
    Side side = new Side();
    client = lightClient(side);

    for (int i = 2; i < 100; i++) {
      announce(i);
    }
    assertThat(client.commandsUntilPong()).containsExactly(REQUEST);

    advance(15);
    side.tick();
    announce(100);
    assertThat(client.commandsUntilPong()).isEmpty();

    advance(64);
    side.tick();
    assertThat(client.commandsUntilPong()).isEmpty();
    advance(1);
    side.tick();
    assertThat(client.commandsUntilPong()).containsExactly(REQUEST);
  }

  @Test
  void anAnswerNobodyAskedForOrAfterTheDeadlineIsSkipped() throws Exception {
    Side side = new Side();
    client = lightClient(side);
    LinkV24 link = side.node.awaitLink();

    answer(signed(2, H1_FIRST));
    assertThat(client.commandsUntilPong()).isEmpty();
    assertThat(side.epoch()).isOne();

    announce(2);
    client.next(CommandV24.POLICY_REQUEST);
    advance(15);
    answer(signed(2, H1_FIRST));
    assertThat(client.commandsUntilPong()).isEmpty();
    assertThat(side.epoch()).isOne();
    assertThat(link.commandsSkipped()).isEqualTo(2);

    advance(65);
    side.tick();
    client.next(CommandV24.POLICY_REQUEST);
    answer(signed(2, H1_FIRST));
    await(() -> side.epoch() == 2);
  }

  @Test
  void anAnnouncementThatOvertakesAnAnswerIsNoFault() throws Exception {
    Side side = new Side();
    client = lightClient(side);

    announce(8);
    client.next(CommandV24.POLICY_REQUEST);
    announce(9);
    answer(signed(8, H1_FIRST));

    // the next request at once, for the higher one
    assertThat(client.commandsUntilPong()).containsExactly(REQUEST);
    answer(signed(9, H1_FIRST));
    await(() -> side.epoch() == 9);
  }

  @Test
  void aStoreThatFailsIsAskedAgainAfterThePauseOnTheSameLink() throws Exception {
    Side side = new Side();
    client = lightClient(side);
    side.store.failSave = true;

    announce(2);
    client.next(CommandV24.POLICY_REQUEST);
    answer(signed(2, H1_FIRST));
    assertThat(client.commandsUntilPong()).isEmpty();
    assertThat(side.epoch()).isOne();

    side.store.failSave = false;
    advance(65);
    side.tick();
    client.next(CommandV24.POLICY_REQUEST);
    answer(signed(2, H1_FIRST));
    await(() -> side.epoch() == 2);
  }

  @Test
  void aWaitingPolicyThatTakesEffectLaterIsAnnounced() throws Exception {
    Side side = new Side();
    client = lightClient(side);
    side.store.failSave = true;
    side.apply(signed(2, H1_FIRST));
    assertThat(client.commandsUntilPong()).isEmpty();

    side.store.failSave = false;
    side.node.context.getNodePolicy().retryPending();

    assertThat(client.commandsUntilPong()).containsExactly(ANNOUNCE);
  }

  @Test
  void aDeliveryThatIsAtFaultClosesTheLink() throws Exception {
    Side side = new Side(3, H1_FIRST);
    byte[] badSignature =
        policies.withBadSignature(
            policies.bytes(9, 0, H1_FIRST, TestPolicies.SIG_SETS), TestPolicies.ED25519);
    // the last two are older than asked for, the one in effect included
    for (byte[] delivered :
        List.of(
            badSignature,
            new byte[] {1, 2, 3},
            new byte[0],
            side.service.signedPolicy(),
            signed(2, H1_FIRST))) {
      client = lightClient(side, 3);
      announce(9);
      client.next(CommandV24.POLICY_REQUEST);

      answer(delivered);

      assertThat(client.raw.closedByNode()).isTrue();
      client.close();
      await(() -> side.node.links.links().isEmpty());
    }
    assertThat(side.epoch()).isEqualTo(3);
  }

  @Test
  void aPolicyBeyondTheLimitsIsNoFault() throws Exception {
    Side side = new Side();
    client = lightClient(side);
    announce(9);
    client.next(CommandV24.POLICY_REQUEST);

    answer(policies.beyondTheLimits(9, 80, 10));

    assertThat(client.commandsUntilPong()).isEmpty();
    assertThat(side.epoch()).isOne();
  }

  @Test
  void theSourceOfAFaultyDeliveryPaysForIt() throws Exception {
    // one token for the connection, one for the fault, none left
    Side side =
        new Side(
            1,
            H1_FIRST,
            nodes.speakers.linkRegistry(),
            settings -> settings.limiter = new SourceRateLimiter(2, 0.0001, 16, System::nanoTime));
    client = lightClient(side);
    announce(9);
    client.next(CommandV24.POLICY_REQUEST);
    answer(new byte[0]);
    assertThat(client.raw.closedByNode()).isTrue();

    try (LinkTestNodes.RawClient next = new LinkTestNodes.RawClient(side.node.port)) {
      assertThat(next.closedByNode()).isTrue();
    }
  }

  @Test
  void aFaultyDeliveryOnADialledLinkCountsAsAFailedDial() {
    Side from = new Side();
    Side to = new Side();
    to.node
        .links
        .commands()
        .register(
            CommandV24.POLICY_REQUEST,
            null,
            request ->
                request.link().send(ANSWER, ServiceCodecV24.encodePolicyAnswer(new byte[1])));
    Peer peer = from.dial(to.node.port);
    LinkV24 link = from.connect(peer);
    await(() -> to.node.established().size() == 1);

    to.apply(signed(2, H1_FIRST));

    await(() -> link.state() == LinkV24.State.CLOSED);
    assertThat(peer.retries).isOne();
  }

  // ---------------------------------------------------------------------------------------------
  // applying

  @Test
  void aLinkUnderAForbiddenSuiteIsClosedAfterAWhileAndComesBackUnderAnother() {
    Side from = new Side();
    Side to = new Side();
    relay = new LinksV24PolicyTest.Relay(to.node.port);
    Peer peer = from.dial(relay.port());
    LinkV24 link = from.connect(peer);
    await(() -> to.node.established().size() == 1);

    from.apply(signed(2, H2_ONLY));
    await(() -> to.epoch() == 2);
    tickAll();
    advance(4);
    tickAll();
    assertThat(link.isEstablished()).isTrue();
    advance(17);
    tickAll();

    await(() -> from.node.links.links().isEmpty() && to.node.links.links().isEmpty());
    assertThat(peer.retries).isZero();
    from.node.redial(peer);
    from.connect(peer);
    assertThat(lastSelectedSuite()).isEqualTo(0x0112);
  }

  @Test
  void aForbiddenLinkWaitsForTheOwnBundleButNoLongerThanAMinute() {
    Side from = new Side();
    Side to = new Side();
    LinkV24 link = from.connect(from.dial(to.node.port));
    await(() -> to.node.established().size() == 1);
    from.node.links.policyExchange().published = () -> false;

    from.apply(signed(2, H2_ONLY));
    advance(59);
    from.tick();
    advance(0);
    from.tick();
    assertThat(link.isEstablished()).isTrue();

    advance(1);
    from.tick();
    advance(21);
    from.tick();
    assertThat(link.isEstablished()).isFalse();
  }

  @Test
  void aLinkToABundleOfARefusedSignatureSetIsClosed() {
    Side from = new Side();
    Side to = new Side();
    LinkV24 link = from.connect(from.dial(to.node.port));
    await(() -> to.node.established().size() == 1);

    from.apply(
        policies.signed(policies.bytes(2, 0, H1_FIRST, List.of(List.of(TestPolicies.SLH_DSA)))));
    from.tick();
    advance(21);
    from.tick();

    assertThat(link.isEstablished()).isFalse();
  }

  @Test
  void aLightClientIsNotRenewedButClosedUnderAForbiddenSuite() throws Exception {
    Side side = new Side();
    client = lightClient(side);
    LinkV24 link = side.node.awaitLink();

    side.apply(signed(2, H2_FIRST));
    announce(2);
    client.commandsUntilPong();
    advance(121);
    side.tick();
    assertThat(link.isEstablished()).isTrue();

    side.apply(signed(3, H2_ONLY));
    side.tick();
    advance(21);
    side.tick();
    assertThat(client.raw.closedByNode()).isTrue();
  }

  @Test
  void aNewOrderOfTheSuitesRenewsALinkOnce() {
    for (boolean atTheDialer : new boolean[] {true, false}) {
      sides.clear();
      Side from = new Side();
      Side to = new Side();
      if (relay != null) {
        relay.close();
      }
      relay = new LinksV24PolicyTest.Relay(to.node.port);
      Peer peer = from.dial(relay.port());
      LinkV24 link = from.connect(peer);
      await(() -> to.node.established().size() == 1);

      (atTheDialer ? from : to).apply(signed(2, H2_FIRST));
      await(() -> from.epoch() == 2 && to.epoch() == 2);
      await(() -> heard(link, 2));
      advance(9);
      tickAll();
      assertThat(link.isEstablished()).isTrue();
      advance(112);
      tickAll();

      await(() -> from.node.links.links().isEmpty() && to.node.links.links().isEmpty());
      assertThat(peer.retries).isZero();
      from.node.redial(peer);
      LinkV24 next = from.connect(peer);
      await(() -> to.node.established().size() == 1);
      assertThat(lastSelectedSuite()).isEqualTo(0x0112);
      advance(300);
      tickAll();
      assertThat(next.isEstablished()).isTrue();
    }
  }

  @Test
  void aPeerThatCannotDoTheFirstSuiteIsRenewedOnlyOnce() {
    Side from = new Side();
    // ships the first suite only
    Side to = new Side(1, H1_FIRST, onlyH1(), settings -> {});
    Peer peer = from.dial(to.node.port);
    LinkV24 link = from.connect(peer);
    await(() -> to.node.established().size() == 1);
    from.apply(signed(2, H2_FIRST));
    await(() -> to.epoch() == 2 && heard(link, 2));
    advance(121);
    from.tick();
    await(() -> from.node.links.links().isEmpty() && to.node.links.links().isEmpty());

    from.node.redial(peer);
    LinkV24 next = from.connect(peer);
    advance(300);
    from.tick();

    assertThat(next.isEstablished()).isTrue();
  }

  @Test
  void aPeerThatHasNotNamedTheNewEpochIsNotRenewed() {
    Side from = new Side();
    Side to = new Side();
    LinkV24 link = from.connect(from.dial(to.node.port));
    await(() -> to.node.established().size() == 1);
    to.store.failSave = true;

    from.apply(signed(2, H2_FIRST));
    advance(121);
    from.tick();

    assertThat(link.isEstablished()).isTrue();
  }

  // ---------------------------------------------------------------------------------------------
  // the time after a change

  @Test
  void dialsRefusedShortlyAfterAChangeCostNoAddressHoweverOften() {
    // the other node needs half a minute for its new bundle: its old one is of a refused set
    Side from = new Side();
    Side to = new Side();
    byte[] otherSet =
        policies.signed(policies.bytes(2, 0, H1_FIRST, List.of(List.of(TestPolicies.SLH_DSA))));
    from.apply(otherSet);
    to.apply(otherSet);
    NodeId id = new NodeId();
    var known = new im.redpanda.routing.graph.Node(from.node.context, id);
    known.addConnectionPoint("127.0.0.1", to.node.port);
    Peer there = new Peer("127.0.0.1", to.node.port);
    there.setNodeId(id);
    from.node.context.getPeerList().add(there);
    Peer back = new Peer("127.0.0.1", from.node.port);
    to.node.context.getPeerList().add(back);

    for (int i = 0; i < 12; i++) {
      dialAndFail(from, there, to);
      dialAndFail(to, back, from);
      advance(3);
    }

    assertThat(there.retries).isZero();
    assertThat(back.retries).isZero();

    // five minutes after the change such a dial counts again
    advance(300);
    dialAndFail(from, there, to);
    dialAndFail(to, back, from);
    assertThat(there.retries).isOne();
    assertThat(back.retries).isOne();
    // and the known node has counted that one only, of all of them
    assertThat(known.incrRetry("127.0.0.1", to.node.port)).isEqualTo(2);
    from.node.context.getPeerList().removeExact(back);
    assertThat(from.node.context.getPeerList().snapshot()).contains(there);
  }

  @Test
  void aDialRefusedForTheSuiteShortlyAfterAChangeIsNotCounted() {
    Side from = new Side();
    from.apply(signed(2, H2_ONLY));
    // the other node does not get the change: it cannot store it
    Side behind = new Side(1, rules(SuiteState.PREFERRED, SuiteState.FORBIDDEN));
    behind.store.failSave = true;
    Peer peer = from.dial(behind.node.port);

    await(() -> !peer.isConnecting && peer.linkV24 == null && from.node.links.links().isEmpty());

    assertThat(behind.epoch()).isOne();
    assertThat(peer.retries).isZero();
  }

  // ---------------------------------------------------------------------------------------------

  private void dialAndFail(Side from, Peer peer, Side to) {
    from.node.redial(peer);
    await(
        () ->
            !peer.isConnecting
                && peer.linkV24 == null
                && from.node.links.links().isEmpty()
                && to.node.links.links().isEmpty());
  }

  /** Whether the other side of this link has named the epoch. */
  private static boolean heard(LinkV24 link, long epoch) {
    return link.policyState().peerEpoch() >= epoch;
  }

  private int lastSelectedSuite() {
    List<byte[]> hellos = relay.toDialer(SERVER_HELLO);
    assertThat(relay.toDialer(ALERT)).isEmpty();
    byte[] frame = hellos.get(hellos.size() - 1);
    try {
      return ServerHello.parseFrom(Arrays.copyOfRange(frame, 5, frame.length)).getSelectedSuite();
    } catch (InvalidProtocolBufferException e) {
      throw new IllegalStateException(e);
    }
  }

  private SuiteRegistry onlyH1() {
    SuiteRegistry build = Protocol24Suites.registry();
    SuiteRegistry.Builder registry = SuiteRegistry.builder().from(nodes.speakers.counting.registry);
    var suite = build.link(SuiteId.of(0x0111)).orElseThrow();
    for (var algId : List.of(suite.kem().algId(), suite.aead().algId(), suite.kdf().algId())) {
      registry.algorithm(algId, build.algorithmName(algId).orElseThrow());
    }
    return registry.link(suite).build();
  }

  private LightClientV24 lightClient(Side side) throws IOException, GeneralSecurityException {
    return lightClient(side, 1);
  }

  private LightClientV24 lightClient(Side side, long epoch)
      throws IOException, GeneralSecurityException {
    LightClientV24 connected = new LightClientV24(nodes, side.node, new NodeId(), epoch);
    side.node.awaitLink();
    await(() -> side.node.awaitLink().policyState().isAttached());
    return connected;
  }

  private void announce(long epoch) throws IOException, GeneralSecurityException {
    client.send(CommandV24.POLICY_ANNOUNCE, ServiceCodecV24.encodePolicyAnnounce(epoch));
  }

  private void answer(byte[] signedPolicy) throws IOException, GeneralSecurityException {
    client.send(CommandV24.POLICY_ANSWER, ServiceCodecV24.encodePolicyAnswer(signedPolicy));
  }
}
