package im.redpanda.transport;

import static im.redpanda.transport.BundleNodesV24.answering;
import static im.redpanda.transport.LinkTestNodes.await;
import static im.redpanda.transport.LinksV24PeerListTest.deliver;
import static im.redpanda.transport.LinksV24PeerListTest.entry;
import static im.redpanda.transport.LinksV24PeerListTest.self;
import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.crypto.identity.BundleVerifier;
import im.redpanda.crypto.identity.Fingerprint;
import im.redpanda.crypto.identity.SigSetPolicy;
import im.redpanda.crypto.identity.UnixClock;
import im.redpanda.crypto.identity.VerifiedBundle;
import im.redpanda.proto.PeerInfoProto;
import im.redpanda.transport.BundleNodesV24.Side;
import java.io.IOException;
import java.lang.reflect.Field;
import java.net.InetAddress;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** What a higher {@code seq} in a peer list sets off, and the limits of it. */
class LinksV24HintTest {

  private static final byte[] NONE = new byte[0];

  private final BundleNodesV24 nodes = new BundleNodesV24();

  @BeforeEach
  void freezeClock() {
    nodes.freezeClock();
  }

  @AfterEach
  void tearDown() throws IOException {
    nodes.close();
  }

  private static BundleExchangeV24 exchange(Side side) {
    return side.node.links.bundleExchange();
  }

  private static byte[] bundleOf(Side side) {
    return side.own.speaker().bundle().signedBundle();
  }

  /** Waits until every search has ended and its outcome is noted. */
  private static void settle(Side node, Side sender) {
    BundleExchangeV24 exchange = exchange(node);
    BundleExchangeV24.State state = node.linkTo(sender).bundleState();
    await(
        () -> {
          synchronized (exchange) {
            return exchange.openFetches() == 0 && state.pending == 0;
          }
        });
  }

  /** Has {@code node} learn the bundles of {@code others} through {@code through}. */
  private static void learn(Side node, Side... others) throws Exception {
    for (Side other : others) {
      assertThat(exchange(node).fetch(other.fingerprint()).get(20, TimeUnit.SECONDS)).isPresent();
    }
  }

  private static List<PeerInfoProto> lie(Side about) {
    return List.of(entry("192.0.2.1", 1, about.fingerprint(), Long.MAX_VALUE).build());
  }

  @Test
  void aNodeThatKeepsNamingAHigherSeqOfItsOwnIsAskedOnceAMinuteAndNobodyElseIs() {
    Side node = nodes.side();
    Side neighbour = nodes.side();
    Side liar = nodes.side();
    node.connect(neighbour);
    liar.connect(neighbour);
    liar.connect(node);
    List<Fingerprint> atLiar = answering(liar, wanted -> NONE);
    List<Fingerprint> atNeighbour = answering(neighbour, wanted -> NONE);
    long seq = liar.seq();

    for (int i = 0; i < 20; i++) {
      deliver(liar, node, List.of(self(liar.fingerprint(), ++seq).build()));
      settle(node, liar);
    }
    assertThat(atLiar).hasSize(1);

    nodes.advance(BundleExchangeV24.SELF_REFETCH);
    deliver(liar, node, List.of(self(liar.fingerprint(), ++seq).build()));
    await(() -> atLiar.size() == 2);
    settle(node, liar);
    assertThat(atNeighbour).isEmpty();
  }

  @Test
  void theWordOfOthersCostsOneFetchInTenMinutes() throws Exception {
    Side node = nodes.side();
    Side liar = nodes.side();
    Side other = nodes.side();
    Side wanted = nodes.side();
    wanted.connect(other);
    node.connect(other);
    learn(node, wanted);
    node.connect(liar);
    List<Fingerprint> asked = answering(liar, any -> NONE);
    answering(other, any -> NONE);

    deliver(liar, node, lie(wanted));
    settle(node, liar);
    deliver(liar, node, lie(wanted));
    assertThat(asked).hasSize(1);

    nodes.advance(BundleExchangeV24.REFETCH.minusSeconds(1));
    deliver(liar, node, lie(wanted));
    assertThat(asked).hasSize(1);
    nodes.advance(Duration.ofSeconds(1));
    deliver(liar, node, lie(wanted));
    await(() -> asked.size() == 2);
  }

  @Test
  void afterThreeHintsThatNothingBorneOutTheSenderIsNotHeardAnyMore() throws Exception {
    Side node = nodes.side();
    Side liar = nodes.side();
    Side holder = nodes.side();
    Side[] wanted = {nodes.side(), nodes.side(), nodes.side(), nodes.side()};
    node.connect(holder);
    for (Side one : wanted) {
      one.connect(holder);
    }
    learn(node, wanted);
    node.connect(liar);
    List<Fingerprint> asked = answering(liar, any -> NONE);
    answering(holder, any -> NONE);
    List<PeerInfoProto> all = new ArrayList<>();
    for (Side one : wanted) {
      all.addAll(lie(one));
    }

    // all four at once: three searches and no more
    deliver(liar, node, all);
    settle(node, liar);
    assertThat(asked).hasSize(3);

    nodes.advance(BundleExchangeV24.REFETCH);
    deliver(liar, node, all);
    deliver(liar, node, List.of(self(liar.fingerprint(), liar.seq() + 1).build()));
    settle(node, liar);
    assertThat(asked).hasSize(3);
  }

  @Test
  void aHintThatComesTrueClearsTheCountOfTheSender() throws Exception {
    Side node = nodes.side();
    Side sender = nodes.side();
    Side holder = nodes.side();
    Side[] wanted = {nodes.side(), nodes.side(), nodes.side(), nodes.side(), nodes.side()};
    node.connect(holder);
    for (Side one : wanted) {
      one.connect(holder);
    }
    learn(node, wanted);
    node.connect(sender);
    AtomicReference<byte[]> renewed = new AtomicReference<>(NONE);
    List<Fingerprint> asked =
        answering(sender, any -> any.equals(wanted[2].fingerprint()) ? renewed.get() : NONE);
    answering(holder, any -> NONE);
    deliver(sender, node, lie(wanted[0]));
    settle(node, sender);
    deliver(sender, node, lie(wanted[1]));
    settle(node, sender);

    wanted[2].renew();
    renewed.set(bundleOf(wanted[2]));
    deliver(
        sender,
        node,
        List.of(entry("192.0.2.1", 1, wanted[2].fingerprint(), wanted[2].seq()).build()));
    settle(node, sender);
    assertThat(node.heldSeq(wanted[2])).isEqualTo(wanted[2].seq());

    deliver(sender, node, lie(wanted[3]));
    settle(node, sender);
    deliver(sender, node, lie(wanted[4]));
    await(() -> asked.size() == 5);
  }

  @Test
  void hintsTheSenderDoesNotAnswerInTimeDoNotCountAgainstIt() throws Exception {
    Side node = nodes.side();
    Side sender = nodes.side();
    Side holder = nodes.side();
    Side[] wanted = {nodes.side(), nodes.side(), nodes.side(), nodes.side()};
    node.connect(holder);
    for (Side one : wanted) {
      one.connect(holder);
    }
    learn(node, wanted);
    node.connect(sender);
    List<Fingerprint> asked = answering(sender, any -> null);
    // what others answer says nothing about the sender
    List<Fingerprint> atHolder = answering(holder, any -> NONE);
    List<PeerInfoProto> three = new ArrayList<>();
    for (int i = 0; i < 3; i++) {
      three.addAll(lie(wanted[i]));
    }
    deliver(sender, node, three);
    await(() -> asked.size() == 3);
    nodes.advance(BundleExchangeV24.ANSWER_DEADLINE);
    exchange(node).tick(node.node.links.nanoTime());
    settle(node, sender);
    assertThat(atHolder).hasSize(3);

    deliver(sender, node, lie(wanted[3]));

    await(() -> asked.size() == 4);
  }

  @Test
  void olderBundlesCountAgainstTheSenderUntilTheNextDay() throws Exception {
    Side node = nodes.side();
    Side sender = nodes.side();
    Side[] wanted = {nodes.side(), nodes.side(), nodes.side(), nodes.side()};
    for (Side one : wanted) {
      node.connect(one);
    }
    learn(node, wanted);
    for (Side one : wanted) {
      node.linkTo(one).close("test");
    }
    await(() -> node.node.established().isEmpty());
    node.connect(sender);
    List<Fingerprint> asked =
        answering(
            sender,
            any -> {
              for (Side one : wanted) {
                if (one.fingerprint().equals(any)) {
                  return bundleOf(one);
                }
              }
              return NONE;
            });
    for (Side one : wanted) {
      deliver(sender, node, lie(one));
      settle(node, sender);
    }
    assertThat(asked).hasSize(BundleExchangeV24.MAX_UNCONFIRMED);

    nodes.advance(Duration.ofDays(1));
    deliver(sender, node, lie(wanted[3]));
    await(() -> asked.size() == BundleExchangeV24.MAX_UNCONFIRMED + 1);
  }

  @Test
  void aSourceHasSixteenHintsADayThatNothingBearsOutOverAllItsConnections() throws Exception {
    Side node = nodes.side();
    Side wanted = nodes.side();
    node.connect(wanted);
    learn(node, wanted);
    node.linkTo(wanted).close("test");
    await(() -> node.node.established().isEmpty());
    Side[] liars = new Side[6];
    for (int i = 0; i < liars.length; i++) {
      liars[i] = nodes.side();
      node.connect(liars[i]);
      answering(liars[i], any -> NONE);
    }
    // a hint that is borne out, from the same address, costs nothing
    Side honest = nodes.side();
    node.connect(honest);
    honest.renew();
    deliver(honest, node, List.of(self(honest.fingerprint(), honest.seq()).build()));
    await(() -> node.heldSeq(honest) == honest.seq());
    settle(node, honest);

    for (Side liar : liars) {
      for (int i = 0; i < BundleExchangeV24.MAX_UNCONFIRMED; i++) {
        nodes.advance(BundleExchangeV24.REFETCH);
        deliver(liar, node, lie(wanted));
        settle(node, liar);
      }
    }

    // every search asks its sender, whose empty answer counts on its link; 18 hints have been sent
    int searched = 0;
    for (Side liar : liars) {
      searched += node.linkTo(liar).bundleState().unconfirmed;
    }
    assertThat(searched).isEqualTo(BundleExchangeV24.UNBORNE_PER_SOURCE);

    nodes.advance(Duration.ofDays(1));
    deliver(liars[5], node, lie(wanted));
    settle(node, liars[5]);
    assertThat(node.linkTo(liars[5]).bundleState().unconfirmed).isOne();
  }

  @Test
  void theSearchesOfOneIpv6NetworkAreCountedTogether() throws Exception {
    BundleExchangeV24 exchange = exchange(nodes.side());

    synchronized (exchange) {
      Object first = exchange.unborneOf(InetAddress.getByName("2001:db8:0:1::1"), 0);
      assertThat((Object) exchange.unborneOf(InetAddress.getByName("2001:db8:0:1:ffff::2"), 0))
          .isSameAs(first);
      assertThat((Object) exchange.unborneOf(InetAddress.getByName("2001:db8:0:2::1"), 0))
          .isNotSameAs(first);
    }
  }

  @Test
  void aBundleOlderThanTheKnownOneCountsAgainstItsSender() {
    Side node = nodes.side();
    Side sender = nodes.side();
    Side wanted = nodes.side();
    byte[] older = bundleOf(wanted);
    wanted.renew();
    node.connect(wanted);
    assertThat(node.heldSeq(wanted)).isEqualTo(wanted.seq());
    node.linkTo(wanted).close("test");
    await(() -> node.node.established().isEmpty());
    node.connect(sender);
    answering(sender, any -> older);

    deliver(sender, node, lie(wanted));
    settle(node, sender);

    assertThat(node.linkTo(sender).bundleState().unconfirmed).isOne();
  }

  @Test
  void aFalseHintDoesNotHoldBackTheTrueOneOfAnotherSender() throws Exception {
    Side node = nodes.side();
    Side liar = nodes.side();
    Side honest = nodes.side();
    Side wanted = nodes.side();
    wanted.connect(honest);
    node.connect(honest);
    learn(node, wanted);
    node.connect(liar);
    answering(liar, any -> NONE);
    AtomicReference<byte[]> held = new AtomicReference<>(NONE);
    answering(honest, any -> held.get());
    deliver(liar, node, lie(wanted));
    settle(node, liar);

    wanted.renew();
    held.set(bundleOf(wanted));
    deliver(
        honest, node, List.of(entry("192.0.2.1", 1, wanted.fingerprint(), wanted.seq()).build()));

    await(() -> node.heldSeq(wanted) == wanted.seq());
  }

  @Test
  void hintsSetOffSixtyFourRequestsOnAConnectionADay() throws Exception {
    Side node = nodes.side();
    Side sender = nodes.side();
    Side one = nodes.side();
    Side two = nodes.side();
    one.connect(sender);
    two.connect(sender);
    node.connect(sender);
    learn(node, one, two);
    List<Fingerprint> asked = answering(sender, any -> NONE);
    LinkV24 link = node.linkTo(sender);
    synchronized (exchange(node)) {
      link.bundleState().hintRequests = BundleExchangeV24.HINT_REQUESTS - 1;
    }

    deliver(sender, node, lie(one));
    settle(node, sender);
    deliver(sender, node, lie(two));
    settle(node, sender);
    assertThat(asked).hasSize(1);

    // what the node wants itself does not count against it
    exchange(node).fetch(two.fingerprint()).get(20, TimeUnit.SECONDS);
    assertThat(asked).hasSize(2);

    nodes.advance(Duration.ofDays(1));
    deliver(sender, node, lie(two));
    await(() -> asked.size() == 3);
  }

  @Test
  void aConnectionThatDeliveredThreeBadSignaturesIsNotAskedForADay() throws Exception {
    Side node = nodes.side();
    Side bad = nodes.side();
    Side wanted = nodes.side();
    node.connect(bad);
    AtomicReference<byte[]> answer = new AtomicReference<>();
    List<Fingerprint> asked = answering(bad, any -> answer.get());

    for (int i = 0; i < BundleExchangeV24.MAX_FAILED; i++) {
      byte[] broken = bundleOf(wanted).clone();
      broken[broken.length - 1 - i] ^= 1;
      answer.set(broken);
      assertThat(exchange(node).fetch(wanted.fingerprint()).get(20, TimeUnit.SECONDS)).isEmpty();
    }
    answer.set(bundleOf(wanted));
    assertThat(exchange(node).fetch(wanted.fingerprint()).get(20, TimeUnit.SECONDS)).isEmpty();
    assertThat(asked).hasSize(BundleExchangeV24.MAX_FAILED);

    nodes.advance(Duration.ofDays(1));
    assertThat(exchange(node).fetch(wanted.fingerprint()).get(20, TimeUnit.SECONDS)).isPresent();
  }

  @Test
  void anOlderBundleDoesNotEndTheSearchForANewerOne() throws Exception {
    Side node = nodes.side();
    Side sender = nodes.side();
    Side other = nodes.side();
    Side wanted = nodes.side();
    wanted.connect(other);
    node.connect(other);
    learn(node, wanted);
    node.connect(sender);
    byte[] older = bundleOf(wanted);
    wanted.renew();
    byte[] newer = bundleOf(wanted);
    List<Fingerprint> atSender = answering(sender, any -> older);
    answering(other, any -> newer);

    deliver(
        sender, node, List.of(entry("192.0.2.1", 1, wanted.fingerprint(), wanted.seq()).build()));

    // the sender is one of those asked, and first of them
    await(() -> node.heldSeq(wanted) == wanted.seq());
    assertThat(atSender).hasSize(1);
  }

  @Test
  void twoOtherNodesAreAskedAtMost() throws Exception {
    Side node = nodes.side();
    List<List<Fingerprint>> asked = new ArrayList<>();
    for (int i = 0; i < 4; i++) {
      Side other = nodes.side();
      node.connect(other);
      asked.add(answering(other, any -> NONE));
    }

    exchange(node).fetch(new Fingerprint(new byte[Fingerprint.LENGTH])).get(20, TimeUnit.SECONDS);

    assertThat(asked.stream().mapToInt(List::size).sum()).isEqualTo(BundleExchangeV24.OTHERS);
  }

  @Test
  void aLightClientIsNotAskedForBundles() throws Exception {
    Side node = nodes.side();
    LightClientV24 client = node.lightClient();

    CompletableFuture<Optional<VerifiedBundle>> fetch =
        exchange(node).fetch(new Fingerprint(new byte[Fingerprint.LENGTH]));

    assertThat(fetch).isCompletedWithValue(Optional.empty());
    assertThat(client.commandsUntilPong()).isEmpty();
  }

  @Test
  void aFetchThatMeetsASearchOnAHintGetsTheKnownBundle() throws Exception {
    Side node = nodes.side();
    Side other = nodes.side();
    other.connect(node);
    AtomicReference<byte[]> answer = new AtomicReference<>();
    List<Fingerprint> asked = answering(other, any -> answer.get());
    deliver(other, node, List.of(self(other.fingerprint(), other.seq() + 1).build()));
    await(() -> asked.size() == 1);
    CompletableFuture<Optional<VerifiedBundle>> fetch = exchange(node).fetch(other.fingerprint());

    other
        .linkTo(node)
        .send(
            im.redpanda.transport.v24.CommandV24.KEY_BUNDLE_ANSWER.type(),
            im.redpanda.transport.v24.BundleCodecV24.encodeAnswer(
                other.fingerprint(), bundleOf(other)));

    assertThat(fetch.get(20, TimeUnit.SECONDS))
        .map(VerifiedBundle::fingerprint)
        .contains(other.fingerprint());
  }

  @Test
  void aFetchThatMeetsASearchOnTheNodesOwnWordAsksOthersToo() {
    Side node = nodes.side();
    Side other = nodes.side();
    Side neighbour = nodes.side();
    other.connect(node);
    node.connect(neighbour);
    List<Fingerprint> atOther = answering(other, any -> null);
    List<Fingerprint> atNeighbour = answering(neighbour, any -> NONE);
    deliver(other, node, List.of(self(other.fingerprint(), other.seq() + 1).build()));
    await(() -> atOther.size() == 1);
    CompletableFuture<Optional<VerifiedBundle>> fetch = exchange(node).fetch(other.fingerprint());

    nodes.advance(BundleExchangeV24.ANSWER_DEADLINE);
    exchange(node).tick(node.node.links.nanoTime());

    await(fetch::isDone);
    assertThat(atNeighbour).hasSize(1);
  }

  @Test
  void openSearchesEndWhenTheNodeStops() {
    Side node = nodes.side();
    Side other = nodes.side();
    node.connect(other);
    List<Fingerprint> asked = answering(other, any -> null);
    CompletableFuture<Optional<VerifiedBundle>> fetch = exchange(node).fetch(other.fingerprint());
    await(() -> asked.size() == 1);

    node.node.links.stop();

    assertThat(fetch).isCompletedWithValue(Optional.empty());
    assertThat(exchange(node).fetch(other.fingerprint())).isCompletedWithValue(Optional.empty());
  }

  @Test
  void aBundleThePolicyNoLongerAcceptsIsStillFetchedAnew() throws Exception {
    Side node = nodes.side();
    Side other = nodes.side();
    other.connect(node);
    List<Fingerprint> asked = answering(other, any -> NONE);
    BundleVerifier verifier = node.node.context.getBundleVerifier();
    Field field = field("policy");
    SigSetPolicy real = (SigSetPolicy) field.get(verifier);
    AtomicBoolean accept = new AtomicBoolean(true);
    field.set(verifier, (SigSetPolicy) set -> accept.get() && real.acceptsSigSet(set));
    accept.set(false);
    assertThat(node.heldSeq(other)).isZero();

    deliver(other, node, List.of(self(other.fingerprint(), other.seq() + 1).build()));

    await(() -> asked.size() == 1);
  }

  @Test
  void anExpiredBundleIsStillFetchedAnew() throws Exception {
    Side node = nodes.side();
    Side other = nodes.side();
    other.connect(node);
    List<Fingerprint> asked = answering(other, any -> NONE);
    BundleVerifier verifier = node.node.context.getBundleVerifier();
    Field field = field("clock");
    UnixClock real = (UnixClock) field.get(verifier);
    field.set(verifier, (UnixClock) () -> real.unixSeconds() + Duration.ofDays(400).toSeconds());
    assertThat(verifier.peek(other.fingerprint())).isEmpty();

    deliver(other, node, List.of(self(other.fingerprint(), other.seq() + 1).build()));

    await(() -> asked.size() == 1);
  }

  private static Field field(String name) throws NoSuchFieldException {
    Field field = BundleVerifier.class.getDeclaredField(name);
    field.setAccessible(true);
    return field;
  }

  @Test
  void theSeqOfAnEntryCountsAlsoWhenItsAddressIsNotKept() throws Exception {
    Side node = nodes.side();
    Side sender = nodes.side();
    Side wanted = nodes.side();
    wanted.connect(sender);
    node.connect(sender);
    learn(node, wanted);
    List<Fingerprint> asked = answering(sender, any -> NONE);

    deliver(
        sender,
        node,
        List.of(entry("example.org", 1, wanted.fingerprint(), Long.MAX_VALUE).build()));

    await(() -> asked.size() == 1);
  }
}
