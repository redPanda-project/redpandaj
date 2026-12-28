package im.redpanda.transport;

import static im.redpanda.transport.LinkTestNodes.await;
import static im.redpanda.transport.v24.FrameTypeV24.ALERT;
import static im.redpanda.transport.v24.FrameTypeV24.POLICY_OFFER;
import static im.redpanda.transport.v24.FrameTypeV24.SERVER_HELLO;
import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.InvalidProtocolBufferException;
import im.redpanda.core.TestNodePolicies;
import im.redpanda.crypto.SuiteId;
import im.redpanda.crypto.identity.Fingerprint;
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
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.ByteBuffer;
import java.security.GeneralSecurityException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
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

  @BeforeEach
  void freezeClock() {
    nodes.freezeClock();
  }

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

    long changedEpoch() {
      return node.links.policyExchange().changedEpoch();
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

    // the applied one is announced, then comes the next request at once, for the higher one
    assertThat(client.commandsUntilPong()).containsExactly(ANNOUNCE, REQUEST);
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

    from.apply(slhOnly(2));
    await(() -> heard(link, 2));
    from.tick();
    advance(4);
    from.tick();
    assertThat(link.isEstablished()).isTrue();
    advance(17);
    from.tick();

    assertThat(link.isEstablished()).isFalse();
  }

  @Test
  void aRefusedSignatureSetWaitsForTheOtherSideToNameTheEpochButNoLongerThanAMinute() {
    Side from = new Side();
    Side to = new Side();
    LinkV24 link = from.connect(from.dial(to.node.port));
    await(() -> to.node.established().size() == 1);
    // the other node does not get the change: it cannot store it
    to.store.failSave = true;

    from.apply(slhOnly(2));
    from.tick();
    advance(39);
    from.tick();
    advance(0);
    from.tick();
    assertThat(link.isEstablished()).isTrue();

    advance(1);
    from.tick();
    advance(20);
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
      awaitChange(2, from, to);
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
  void aPeerThatCannotDoTheFirstSuiteIsNotRenewed() {
    Side from = new Side();
    // ships the first suite only
    Side to = new Side(1, H1_FIRST, onlyH1(), settings -> {});
    LinkV24 link = from.connect(from.dial(to.node.port));
    await(() -> to.node.established().size() == 1);
    from.apply(signed(2, H2_FIRST));
    await(() -> to.epoch() == 2 && heard(link, 2));
    advance(121);
    from.tick();

    assertThat(link.isEstablished()).isTrue();
  }

  @Test
  void aSuiteThatTheOldPolicyForbadeIsNotTakenForOneThePeerLacks() {
    List<SuiteRule> h1Only = rules(SuiteState.PREFERRED, SuiteState.FORBIDDEN);
    Side from = new Side(1, h1Only);
    Side to = new Side(1, h1Only);
    LinkV24 link = from.connect(from.dial(to.node.port));
    await(() -> to.node.established().size() == 1);
    from.apply(signed(2, H2_FIRST));
    await(() -> to.epoch() == 2 && heard(link, 2));
    advance(121);
    from.tick();

    assertThat(link.isEstablished()).isFalse();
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
    advance(300);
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
    // the other node does not get the change: it cannot store it
    Side behind = new Side(1, rules(SuiteState.PREFERRED, SuiteState.FORBIDDEN));
    behind.store.failSave = true;
    advance(300);
    from.apply(signed(2, H2_ONLY));
    Peer peer = from.dial(behind.node.port);

    await(() -> !peer.isConnecting && peer.linkV24 == null && from.node.links.links().isEmpty());

    assertThat(behind.epoch()).isOne();
    assertThat(peer.retries).isZero();
  }

  @Test
  void aNewDialToANodeWithTheOldOrderIsRenewed() {
    Side from = new Side(2, H2_FIRST);
    Side to = new Side(1, H1_FIRST);
    relay = new LinksV24PolicyTest.Relay(to.node.port);
    LinkV24 link = from.connect(from.dial(relay.port()));
    await(() -> to.changedEpoch() == 2 && heard(link, 2));
    assertThat(lastSelectedSuite()).isEqualTo(0x0111);
    advance(9);
    from.tick();
    assertThat(link.isEstablished()).isTrue();
    advance(112);
    from.tick();

    assertThat(link.isEstablished()).as("renewed").isFalse();
  }

  @Test
  void aDialJustAfterAChangeToANodeWithTheOldOrderIsRenewed() {
    Side from = new Side();
    from.apply(signed(2, H2_FIRST));
    advance(600);
    Side to = new Side(1, H1_FIRST);
    LinkV24 link = from.connect(from.dial(to.node.port));
    await(() -> to.changedEpoch() == 2 && heard(link, 2));
    // counted from the link, not from the change long ago
    advance(9);
    from.tick();
    assertThat(link.isEstablished()).isTrue();
    advance(112);
    from.tick();

    assertThat(link.isEstablished()).as("renewed").isFalse();
  }

  @Test
  void aNodeWhoseHelloKeepsNamingAnOldEpochIsRenewedTwiceAtMost() {
    Side from = new Side(2, H2_FIRST);
    Side to = new Side(1, H1_FIRST);
    // its hellos keep naming epoch 1; it says that it has epoch 2
    to.store.failSave = true;
    Peer peer = from.dial(to.node.port);
    for (int renewal = 0; renewal <= 2; renewal++) {
      if (renewal > 0) {
        from.node.redial(peer);
      }
      LinkV24 link = from.connect(peer);
      await(() -> to.node.established().size() == 1);
      to.node.established().get(0).send(ANNOUNCE, ServiceCodecV24.encodePolicyAnnounce(2));
      await(() -> heard(link, 2));
      advance(121);
      from.tick();

      assertThat(link.isEstablished()).as("link " + renewal).isEqualTo(renewal == 2);
      if (renewal < 2) {
        await(() -> from.node.links.links().isEmpty() && to.node.links.links().isEmpty());
      }
    }
    assertThat(to.epoch()).isOne();
  }

  @Test
  void aChangeWhileALinkIsBeingAttachedIsAnnounced() throws Exception {
    Side from = new Side();
    Side to = new Side();
    LinkV24 link = from.connect(from.dial(to.node.port));
    await(() -> to.node.established().size() == 1 && link.policyState().isAttached());
    var state = link.policyState();
    var attached = PolicyExchangeV24.State.class.getDeclaredField("attached");
    attached.setAccessible(true);
    Thread worker;
    synchronized (state) {
      attached.set(state, false); // as before the first traffic frame
      worker = new Thread(() -> from.node.links.policyExchange().attached(link));
      worker.start();
      while (worker.getState() != Thread.State.BLOCKED) {
        Thread.onSpinWait();
      }
      from.apply(signed(2, H1_FIRST));
    }
    worker.join();

    await(() -> to.epoch() == 2);
  }

  @Test
  void aSideThatGotThePolicyInTheHandshakeSaysSo() {
    Side from = new Side();
    Side to = new Side(2, H1_FIRST);
    from.connect(from.dial(to.node.port));
    LinkV24 accepted = to.node.awaitLink();

    await(() -> heard(accepted, 2));
  }

  @Test
  void aRequestWhoseAnswerIsBeingAppliedDoesNotTimeOut() throws Exception {
    Side side = new Side();
    client = lightClient(side);
    announce(8);
    client.next(CommandV24.POLICY_REQUEST);
    announce(9);
    assertThat(client.commandsUntilPong()).isEmpty();
    var saving = new CountDownLatch(1);
    var release = new CountDownLatch(1);
    side.store.duringSave =
        () -> {
          saving.countDown();
          try {
            release.await();
          } catch (InterruptedException e) {
            throw new IllegalStateException(e);
          }
        };

    answer(signed(8, H1_FIRST));
    assertThat(saving.await(20, TimeUnit.SECONDS)).isTrue();
    advance(15);
    side.tick();
    release.countDown();

    // no pause: the next request at once, for the higher epoch
    client.next(CommandV24.POLICY_ANNOUNCE);
    client.next(CommandV24.POLICY_REQUEST);
  }

  @Test
  void anAnswerThatBringsNothingIsNotAskedForAgainAtOnce() throws Exception {
    Side side = new Side();
    client = lightClient(side);
    side.store.failSave = true;
    side.apply(signed(2, H1_FIRST));
    side.store.failSave = false;
    side.store.content = policies.beyondTheLimits(5, 80, 10);
    announce(5);
    client.next(CommandV24.POLICY_REQUEST);
    answer(signed(5, H1_FIRST));

    assertThat(client.commandsUntilPong()).isEmpty();
    assertThat(side.epoch()).isOne();
  }

  @Test
  void aRequestIsNotAnsweredIfTheHelloNamedTheEpoch() throws Exception {
    Side side = new Side(2, H1_FIRST);
    client = lightClient(side, 2);

    client.send(CommandV24.POLICY_REQUEST, new byte[0]);

    assertThat(client.commandsUntilPong()).isEmpty();
  }

  @Test
  void anAddressThatIsAtFaultAgainAndAgainLeavesTheList() {
    for (boolean known : new boolean[] {false, true}) {
      sides.clear();
      Side from = new Side();
      Side to = new Side(2, H1_FIRST);
      if (relay != null) {
        relay.close();
      }
      relay = new LinksV24PolicyTest.Relay(to.node.port);
      relay.change = (toAcceptor, frame, back) -> frame[0] == POLICY_OFFER ? new byte[0] : frame;
      answersWithAFaultyPolicy(to);
      Peer peer = new Peer("127.0.0.1", relay.port());
      if (known) {
        NodeId id = new NodeId();
        new im.redpanda.routing.graph.Node(from.node.context, id)
            .addConnectionPoint("127.0.0.1", relay.port());
        peer.setNodeId(id);
      }
      from.node.context.getPeerList().add(peer);
      int faults = known ? 11 : 5;
      for (int i = 1; i <= faults; i++) {
        int counted = i;
        from.node.redial(peer);
        await(
            () ->
                !peer.isConnecting
                    && peer.linkV24 == null
                    && from.node.links.links().isEmpty()
                    && peer.retries >= counted);
        assertThat(peer.retries).isEqualTo(i);
      }
      assertThat(peer.wasLinkedV24Recently(from.node.links.nanoTime())).isFalse();

      new OutboundHandler(from.node.context).runOnce();

      assertThat(from.node.context.getPeerList().snapshot()).doesNotContain(peer);
    }
  }

  @Test
  void anAddressAtFaultLosesTheProtectionOfALinkThatWasSeenAlive() {
    Side from = new Side();
    Side to = new Side();
    answersWithAFaultyPolicy(to);
    Peer peer = from.dial(to.node.port);
    from.connect(peer);
    await(() -> to.node.established().size() == 1);
    new OutboundHandler(from.node.context).runOnce();
    assertThat(peer.wasLinkedV24Recently(from.node.links.nanoTime())).isTrue();

    to.node.established().get(0).send(ANNOUNCE, ServiceCodecV24.encodePolicyAnnounce(5));
    await(() -> peer.linkV24 == null && peer.retries >= 1);

    assertThat(peer.wasLinkedV24Recently(from.node.links.nanoTime())).isFalse();
  }

  @Test
  void whatAPassNotesWhileAFaultyLinkStillStandsDoesNotOutliveIt() {
    Side from = new Side();
    Side to = new Side();
    Peer peer = from.dial(to.node.port);
    LinkV24 link = from.connect(peer);

    link.markAtFault();
    peer.linkedV24(from.node.links.nanoTime()); // as a pass does for a live link
    link.close("test");

    await(() -> peer.linkV24 == null);
    assertThat(peer.wasLinkedV24Recently(from.node.links.nanoTime())).isFalse();
  }

  @Test
  void aFaultFoundAfterTheLinkHasEndedTakesTheProtectionToo() {
    Side from = new Side();
    Side to = new Side();
    Peer peer = from.dial(to.node.port);
    LinkV24 link = from.connect(peer);
    link.close("test");
    await(() -> peer.linkV24 == null);
    assertThat(peer.wasLinkedV24Recently(from.node.links.nanoTime())).isTrue();

    from.node.links.penalizePolicy(link);

    assertThat(peer.wasLinkedV24Recently(from.node.links.nanoTime())).isFalse();
  }

  @Test
  void faultsFadeAfterALinkThatLivedAnHour() {
    Side from = new Side();
    Side to = new Side();
    Peer peer = from.dial(to.node.port);
    LinkV24 link = from.connect(peer);
    peer.foundAtFaultV24(4, from.node.links.nanoTime());
    advance(3599);
    link.close("test");
    await(() -> from.node.links.links().isEmpty() && to.node.links.links().isEmpty());
    assertThat(peer.faultAttempts).isEqualTo(4);

    from.node.redial(peer);
    link = from.connect(peer);
    advance(3600);
    link.close("test");

    await(() -> peer.faultAttempts == 0);
  }

  @Test
  void faultsFadeADayAfterTheLastOne() {
    Side from = new Side();
    Side to = new Side();
    Peer peer = new Peer("127.0.0.1", to.node.port);
    from.node.context.getPeerList().add(peer);
    peer.foundAtFaultV24(4, from.node.links.nanoTime());
    advance(24 * 3600 - 1);
    from.node.redial(peer);
    LinkV24 link = from.connect(peer);
    assertThat(peer.faultAttempts).isEqualTo(4);
    link.close("test");
    await(() -> from.node.links.links().isEmpty() && to.node.links.links().isEmpty());

    advance(1);
    from.node.redial(peer);
    from.connect(peer);

    assertThat(peer.faultAttempts).isZero();
  }

  @Test
  void aFurtherChangeThatRefusesALinkDrawsItsCloseTimeAnew() {
    Side from = new Side();
    Side to = new Side();
    LinkV24 link = from.connect(from.dial(to.node.port));
    await(() -> to.node.established().size() == 1);
    from.apply(slhOnly(2));
    await(() -> heard(link, 2));
    awaitChange(2, from);
    from.tick();
    advance(4);
    from.tick();
    assertThat(link.isEstablished()).isTrue();
    to.store.failSave = true;
    from.apply(slhOnly(3));
    awaitChange(3, from);
    advance(39);
    from.tick();
    assertThat(link.isEstablished()).as("waits for the other side").isTrue();
    advance(1);
    from.tick();

    assertThat(link.isEstablished()).as("gets a new 5 to 20 s").isTrue();
  }

  @Test
  void aNodeIsAlsoToldOfAChangeIfItHasNamedAHigherEpoch() throws Exception {
    Side side = new Side();
    client = lightClient(side);
    announce(8);
    client.next(CommandV24.POLICY_REQUEST);

    side.apply(signed(2, H1_FIRST));

    client.next(CommandV24.POLICY_ANNOUNCE);
  }

  @Test
  void renewalsAreCountedPerNodeAndAnewForEveryEpoch() {
    PolicyExchangeV24 exchange = new Side().node.links.policyExchange();

    assertThat(exchange.countRenewal(fingerprint(1), 2)).isTrue();
    assertThat(exchange.countRenewal(fingerprint(1), 2)).isTrue();
    assertThat(exchange.countRenewal(fingerprint(1), 2)).isFalse();
    assertThat(exchange.countRenewal(fingerprint(2), 2)).isTrue();
    assertThat(exchange.countRenewal(fingerprint(1), 3)).isTrue();
  }

  @Test
  void manyNewIdentitiesDoNotEndTheRenewalsOfOtherNodes() {
    PolicyExchangeV24 exchange = new Side().node.links.policyExchange();
    int kept = PolicyExchangeV24.MAX_RENEWED_NODES;
    for (int node = 0; node < kept; node++) {
      assertThat(exchange.countRenewal(fingerprint(node), 2)).isTrue();
    }
    assertThat(exchange.countRenewal(fingerprint(0), 2)).isTrue();
    assertThat(exchange.countRenewal(fingerprint(0), 2)).as("still counted").isFalse();

    assertThat(exchange.countRenewal(fingerprint(kept), 2)).as("one more").isTrue();

    // the oldest made room for it, the next one did not
    assertThat(exchange.countRenewal(fingerprint(1), 2)).isTrue();
    assertThat(exchange.countRenewal(fingerprint(1), 2)).isFalse();
    assertThat(exchange.countRenewal(fingerprint(0), 2)).isTrue();
  }

  @Test
  void aLinkIsNotRenewedBeforeTheChangeIsTakenNoteOf() {
    Side from = new Side();
    Side to = new Side();
    LinkV24 link = from.connect(from.dial(to.node.port));
    await(() -> to.node.established().size() == 1);
    from.apply(signed(2, H1_FIRST));
    awaitChange(2, from);
    // in effect, but the listeners have not been told
    from.service.accept(signed(3, H2_FIRST));
    to.apply(signed(3, H2_FIRST));
    await(() -> heard(link, 3));
    advance(121);
    from.tick();

    assertThat(link.isEstablished()).isTrue();
  }

  @Test
  void aSuiteTheOtherSideDoesNotNameUnderTheNewPolicyNeedsNoRenewal() {
    Side from = new Side();
    Side to = new Side(2, H2_FIRST, onlyH1(), settings -> {});
    LinkV24 link = from.connect(from.dial(to.node.port));
    await(() -> from.epoch() == 2);
    awaitChange(2, from);
    advance(121);
    from.tick();

    assertThat(link.isEstablished()).isTrue();
  }

  @Test
  void linksUnderAForbiddenSuiteAreNotAllClosedAtOnce() throws Exception {
    Side side = new Side();
    List<LightClientV24> clients = new ArrayList<>();
    try {
      for (int i = 0; i < 6; i++) {
        clients.add(new LightClientV24(nodes, side.node, new NodeId(), 1));
      }
      await(
          () ->
              side.node.established().size() == 6
                  && side.node.established().stream()
                      .allMatch(link -> link.policyState().isAttached()));
      List<LinkV24> links = side.node.established();
      side.apply(signed(2, H2_ONLY));

      assertThat(secondsInWhichTheyClose(side, links, 30)).hasSizeGreaterThan(1);
    } finally {
      for (LightClientV24 each : clients) {
        each.close();
      }
    }
  }

  @Test
  void linksAreNotAllRenewedAtOnce() {
    Side from = new Side();
    List<LinkV24> links = new ArrayList<>();
    List<Side> others = new ArrayList<>();
    for (int i = 0; i < 4; i++) {
      Side to = new Side();
      others.add(to);
      links.add(from.connect(from.dial(to.node.port)));
    }
    from.apply(signed(2, H2_FIRST));
    await(() -> others.stream().allMatch(to -> to.changedEpoch() == 2));
    await(() -> links.stream().allMatch(link -> heard(link, 2)));

    assertThat(secondsInWhichTheyClose(from, links, 130)).hasSizeGreaterThan(1);
  }

  @Test
  void anAddressThatClosesBeforeItHasSeenAnythingCountsAfterAChangeToo() throws Exception {
    Side from = new Side();
    from.apply(signed(2, H1_FIRST));
    try (ServerSocket silent = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
      Peer peer = from.dial(silent.getLocalPort());
      silent.accept().close();
      await(() -> !peer.isConnecting && from.node.links.links().isEmpty());

      assertThat(peer.retries).isOne();
    }
  }

  @Test
  void aDialRefusedForTheSuiteShortlyAfterAStartIsNotCounted() {
    Side from = new Side(2, H2_ONLY);
    Side behind = new Side(1, rules(SuiteState.PREFERRED, SuiteState.FORBIDDEN));
    behind.store.failSave = true;
    Peer peer = from.dial(behind.node.port);

    await(() -> !peer.isConnecting && peer.linkV24 == null && from.node.links.links().isEmpty());

    assertThat(peer.retries).isZero();
  }

  // ---------------------------------------------------------------------------------------------

  /** Runs the timer of this side once a second and notes when the links are found closed. */
  private Set<Integer> secondsInWhichTheyClose(Side side, List<LinkV24> links, int seconds) {
    Set<LinkV24> open = new HashSet<>(links);
    Set<Integer> closed = new HashSet<>();
    for (int second = 1; second <= seconds; second++) {
      advance(1);
      side.tick();
      if (open.removeIf(link -> !link.isEstablished())) {
        closed.add(second);
      }
    }
    assertThat(open).isEmpty();
    return closed;
  }

  /** Waits until the change has reached these nodes and their exchange has taken note of it. */
  private static void awaitChange(long epoch, Side... changed) {
    for (Side side : changed) {
      await(() -> side.changedEpoch() == epoch);
    }
  }

  private byte[] slhOnly(long epoch) {
    return policies.signed(
        policies.bytes(epoch, 0, H1_FIRST, List.of(List.of(TestPolicies.SLH_DSA))));
  }

  private static void answersWithAFaultyPolicy(Side side) {
    side.node
        .links
        .commands()
        .register(
            CommandV24.POLICY_REQUEST,
            null,
            request ->
                request.link().send(ANSWER, ServiceCodecV24.encodePolicyAnswer(new byte[1])));
  }

  private static Fingerprint fingerprint(int number) {
    return new Fingerprint(ByteBuffer.allocate(32).putInt(number).array());
  }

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
