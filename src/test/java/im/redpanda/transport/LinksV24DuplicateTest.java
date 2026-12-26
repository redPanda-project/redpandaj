package im.redpanda.transport;

import static im.redpanda.transport.LinkTestNodes.await;
import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.crypto.identity.IdentitySpeaker;
import im.redpanda.identity.crypt.SecureRandoms;
import im.redpanda.ops.Settings;
import im.redpanda.transport.LinkTestNodes.Logged;
import im.redpanda.transport.LinkTestNodes.Node;
import im.redpanda.transport.LinkTestNodes.Settings24;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.logging.log4j.Level;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** A node that dials itself, and two nodes with more than one connection between them. */
class LinksV24DuplicateTest {

  /** More of them with {@code -Dredpanda.test.duplicateRounds=200}. */
  private static final int ROUNDS = Integer.getInteger("redpanda.test.duplicateRounds", 10);

  private final LinkTestNodes nodes = new LinkTestNodes();
  private final List<AutoCloseable> open = new ArrayList<>();

  /** Two identities; the first has the smaller fingerprint. */
  private final IdentitySpeaker smaller;

  private final IdentitySpeaker larger;

  LinksV24DuplicateTest() {
    IdentitySpeaker one = nodes.speakers.node().speaker();
    IdentitySpeaker other = nodes.speakers.node().speaker();
    boolean ordered =
        Arrays.compareUnsigned(one.fingerprint().bytes(), other.fingerprint().bytes()) < 0;
    smaller = ordered ? one : other;
    larger = ordered ? other : one;
  }

  @AfterEach
  void tearDown() throws Exception {
    for (AutoCloseable one : open) {
      one.close();
    }
    nodes.close();
  }

  private Node node(IdentitySpeaker identity) {
    return node(identity, () -> {});
  }

  private Node node(IdentitySpeaker identity, Runnable onNonce) {
    Settings24 settings = new Settings24();
    settings.identity = identity;
    settings.nonces =
        () -> {
          onNonce.run();
          return SecureRandoms.randomBytes(32);
        };
    return nodes.node(settings);
  }

  private TestRelay relayTo(Node node) throws IOException {
    TestRelay relay = new TestRelay(node.port);
    open.add(relay);
    return relay;
  }

  /** A peer of {@code from} at a port, not dialled yet. */
  private static Peer peerAt(Node from, int port) {
    Peer peer = new Peer("127.0.0.1", port);
    from.context.getPeerList().add(peer);
    return peer;
  }

  private static boolean settled(Peer peer) {
    return !peer.isConnecting && (peer.linkV24 == null || peer.linkV24.isEstablished());
  }

  /** Exactly one link on each side, both established. */
  private static boolean oneLinkEach(Node a, Node b) {
    return a.links.links().size() == 1
        && b.links.links().size() == 1
        && a.established().size() == 1
        && b.established().size() == 1;
  }

  /** The link carries a PING there and back in both directions. */
  private void assertAlive(Node a, Node b) {
    LinkV24 atA = a.established().get(0);
    LinkV24 atB = b.established().get(0);
    long pongsA = atA.pongsReceived();
    long pongsB = atB.pongsReceived();
    nodes.advance(Duration.ofSeconds(2));
    a.links.tick();
    b.links.tick();
    await(() -> atA.pongsReceived() > pongsA && atB.pongsReceived() > pongsB);
    assertThat(atA.isEstablished()).isTrue();
    assertThat(atB.isEstablished()).isTrue();
  }

  /** Freezes the relay once no answer is under way that would make {@code link} fresh again. */
  private static void freeze(TestRelay relay, LinkV24 link) {
    await(() -> link.pongsReceived() > 0);
    relay.freeze();
  }

  /** A round of the outbound thread that finds nothing to dial and drops nothing. */
  private static void assertNothingToDial(Node node, Peer... peers) {
    new OutboundHandler(node.context).runOnce();
    for (Peer peer : peers) {
      assertThat(peer.isConnecting).isFalse();
      assertThat(peer.retries).isZero();
      assertThat(node.context.getPeerList().snapshot()).contains(peer);
    }
  }

  @Test
  void aNodeThatDialsItselfClosesBeforeItShowsItsIdentity() {
    Node a = node(smaller);
    try (Logged log = new Logged(Level.INFO, LinkV24.class)) {
      Peer peer = a.dial(a);

      await(() -> a.links.links().isEmpty() && a.accepted.get() == 1 && peer.linkV24 == null);
      assertThat(log.messages).containsExactly("connected to ourselves, disconnecting");
      assertThat(a.context.getPeerList().snapshot()).doesNotContain(peer);
    }
    assertThat(a.links.bookedNodeLinks()).isZero();
    assertThat(a.halfOpen()).isZero();
  }

  /** Both dial at once. In every second round both connections are under way before either ends. */
  @Test
  void twoNodesThatDialEachOtherAtTheSameMomentKeepExactlyOneLink() {
    AtomicReference<CountDownLatch> bothAccepting = new AtomicReference<>();
    Node a = node(smaller, () -> meet(bothAccepting));
    Node b = node(larger, () -> meet(bothAccepting));

    for (int round = 0; round < ROUNDS; round++) {
      bothAccepting.set(round % 2 == 0 ? new CountDownLatch(2) : null);
      Peer toB = peerAt(a, b.port);
      Peer toA = peerAt(b, a.port);
      int accepted = a.accepted.get() + b.accepted.get();

      CountDownLatch start = new CountDownLatch(1);
      Thread other =
          new Thread(
              () -> {
                await(() -> start.getCount() == 0);
                b.redial(toA);
              });
      other.start();
      start.countDown();
      a.redial(toB);

      await(
          () ->
              a.accepted.get() + b.accepted.get() == accepted + 2
                  && settled(toA)
                  && settled(toB)
                  && oneLinkEach(a, b));
      assertThat(a.established().get(0).isDialer()).as("round %s", round).isTrue();
      assertThat(b.established().get(0).isDialer()).as("round %s", round).isFalse();
      assertAlive(a, b);
      assertNothingToDial(a, toB);
      assertNothingToDial(b, toA);

      a.established().get(0).close("round over");
      await(() -> a.links.links().isEmpty() && b.links.links().isEmpty());
      assertThat(a.links.bookedNodeLinks()).isZero();
      assertThat(b.links.bookedNodeLinks()).isZero();
      a.context.getPeerList().removeExact(toB);
      b.context.getPeerList().removeExact(toA);
    }
  }

  /**
   * Holds the answer of an accepting node until the other node is answering too. Its nonce is drawn
   * on the thread for accepted links; that of an own hello is not.
   */
  private static void meet(AtomicReference<CountDownLatch> latch) {
    CountDownLatch current = latch.get();
    if (current == null || !Thread.currentThread().getName().startsWith("link24-worker")) {
      return;
    }
    current.countDown();
    try {
      assertThat(current.await(10, TimeUnit.SECONDS)).isTrue();
    } catch (InterruptedException e) {
      throw new IllegalStateException(e);
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void theLinkTheSmallerNodeHasDialledStaysWhicheverDialsFirst(boolean smallerFirst) {
    Node a = node(smaller);
    Node b = node(larger);
    Node first = smallerFirst ? a : b;
    Node second = smallerFirst ? b : a;
    Peer firstPeer = first.dial(second);
    await(() -> settled(firstPeer) && oneLinkEach(a, b));

    Peer secondPeer = second.dial(first);

    await(
        () ->
            first.accepted.get() == 1
                && settled(secondPeer)
                && oneLinkEach(a, b)
                && a.established().get(0).isDialer());
    assertThat(b.established().get(0).isDialer()).isFalse();
    assertAlive(a, b);
    assertNothingToDial(a, smallerFirst ? firstPeer : secondPeer);
    assertNothingToDial(b, smallerFirst ? secondPeer : firstPeer);
  }

  @Test
  void twoAddressesOfOneNodeGiveOneLinkAndTheSecondOneShowsNoIdentity() throws Exception {
    AtomicReference<CountDownLatch> bothAnswering = new AtomicReference<>(new CountDownLatch(2));
    Node a = node(smaller);
    Node b = node(larger, () -> meet(bothAnswering));
    TestRelay second = relayTo(b);
    Peer direct = peerAt(a, b.port);
    Peer relayed = peerAt(a, second.port());

    try (Logged log = new Logged(Level.INFO, LinkV24.class)) {
      a.redial(direct);
      a.redial(relayed);

      await(() -> settled(direct) && settled(relayed) && oneLinkEach(a, b));
      // one for each side of the one link: the other one has not reached the node
      assertThat(log.messages).hasSize(2);
    }
    assertThat(a.links.bookedNodeLinks()).isOne();
    assertThat(b.links.bookedNodeLinks()).isOne();
    assertThat(direct.fingerprintV24).isEqualTo(larger.fingerprint());
    assertThat(relayed.fingerprintV24).isEqualTo(larger.fingerprint());
    assertNothingToDial(a, direct, relayed);
  }

  @Test
  void aSecondAddressOfALinkedNodeIsDialledOnceAndThenLeftAlone() throws Exception {
    Node a = node(smaller);
    Node b = node(larger);
    Peer direct = a.dial(b);
    await(() -> settled(direct) && oneLinkEach(a, b));
    Peer relayed = peerAt(a, relayTo(b).port());
    OutboundHandler outbound = new OutboundHandler(a.context);

    outbound.runOnce();
    assertThat(relayed.retries).isLessThanOrEqualTo(1);
    await(() -> b.accepted.get() == 2 && settled(relayed) && oneLinkEach(a, b));

    assertThat(relayed.linkV24).isNull();
    assertThat(direct.linkV24).isSameAs(a.established().get(0));
    assertNothingToDial(a, direct, relayed);
    assertThat(b.accepted).hasValue(2);
  }

  @Test
  void theAddressesOfOneNodeCountAsOneConnection() throws Exception {
    Node a = node(smaller);
    Node b = node(larger);
    Node c = nodes.node();
    Peer direct = a.dial(b);
    await(() -> settled(direct) && oneLinkEach(a, b));
    Peer relayed = peerAt(a, relayTo(b).port());
    a.redial(relayed);
    await(() -> b.accepted.get() == 2 && settled(relayed) && oneLinkEach(a, b));
    Peer third = peerAt(a, c.port);
    int minimum = Settings.MIN_CONNECTIONS;
    Settings.MIN_CONNECTIONS = 2;
    try {
      // one node is linked, not two: the third one is still wanted
      new OutboundHandler(a.context).runOnce();
      await(() -> c.accepted.get() == 1 && settled(third));
    } finally {
      Settings.MIN_CONNECTIONS = minimum;
    }
    assertThat(third.linkV24).isNotNull();
  }

  @Test
  void theAcceptorClosesTheOlderOfTwoConnectionsFromOneNode() throws Exception {
    Node a = node(smaller);
    Node before = node(larger);
    TestRelay relay = relayTo(a);
    Peer old = peerAt(before, relay.port());
    before.redial(old);
    await(() -> settled(old) && oneLinkEach(a, before));
    LinkV24 older = a.established().get(0);
    relay.freeze();

    Node restarted = node(larger);
    Peer peer = restarted.dial(a);

    await(() -> settled(peer) && older.state() == LinkV24.State.CLOSED);
    await(() -> oneLinkEach(a, restarted));
    assertThat(a.links.bookedNodeLinks()).isOne();
    assertAlive(a, restarted);
  }

  /**
   * The restarted node is gone without a reset, so this node still holds the link it has dialled to
   * it. A restart takes a second at least; the outbound thread waits as little between two tries.
   */
  @ParameterizedTest
  @CsvSource({"true, 1, 4", "false, 0, 0"})
  void aNodeThatRestartedWithoutAResetIsBackWithinSeconds(
      boolean isLarger, int leastRefused, int mostRefused) throws Exception {
    Node a = node(isLarger ? smaller : larger);
    Node before = node(isLarger ? larger : smaller);
    TestRelay relay = relayTo(before);
    Peer old = peerAt(a, relay.port());
    a.redial(old);
    await(() -> settled(old) && oneLinkEach(a, before));
    LinkV24 stale = a.established().get(0);
    freeze(relay, stale);

    Node restarted = node(isLarger ? larger : smaller);
    Peer peer = peerAt(restarted, a.port);
    OutboundHandler outbound = new OutboundHandler(restarted.context);
    int attempts = 0;
    do {
      nodes.advance(Duration.ofSeconds(1));
      a.links.tick();
      outbound.runOnce();
      attempts++;
      int expected = attempts;
      await(() -> a.accepted.get() == expected && settled(peer));
    } while (peer.linkV24 == null && attempts < 10);

    // four tries of a second each before the link is dead; fewer on a slow machine
    assertThat(attempts - 1).isBetween(leastRefused, mostRefused);
    assertThat(restarted.context.getPeerList().snapshot()).contains(peer);
    assertThat(peer.retries).isZero();
    await(() -> restarted.established().size() == 1);
    if (isLarger) {
      assertThat(stale.state()).isEqualTo(LinkV24.State.CLOSED);
      await(() -> a.established().size() == 1);
    } else {
      // the larger node closes nothing: the dead link ends with the PONG timeout
      assertThat(stale.state()).isEqualTo(LinkV24.State.ESTABLISHED);
      nodes.advance(Duration.ofSeconds(66));
      a.links.tick();
      assertThat(stale.state()).isEqualTo(LinkV24.State.CLOSED);
    }
  }

  @Test
  void aDeadDialledLinkDoesNotKeepTheNextOneOut() throws Exception {
    Node a = node(smaller);
    Node b = node(larger);
    TestRelay relay = relayTo(b);
    Peer old = peerAt(a, relay.port());
    a.redial(old);
    await(() -> settled(old) && oneLinkEach(a, b));
    LinkV24 stale = a.established().get(0);
    freeze(relay, stale);
    nodes.advance(Duration.ofSeconds(6));

    Peer peer = a.dial(b);

    await(() -> settled(peer) && peer.linkV24 != null && stale.state() == LinkV24.State.CLOSED);
    assertThat(a.links.bookedNodeLinks()).isOne();
  }

  /**
   * The link closes on another thread before it is in the books, after which nothing would take it
   * out again.
   */
  @ParameterizedTest
  @CsvSource({"reserve, true", "authenticated, true", "authenticated, false"})
  void aLinkClosedOnItsWayIntoTheBooksDoesNotStayThere(String step, boolean onDialer) {
    AtomicReference<LinksV24> links = new AtomicReference<>();
    AtomicBoolean closed = new AtomicBoolean();
    Settings24 closing = new Settings24();
    closing.identity = onDialer ? smaller : larger;
    closing.onClock =
        () -> {
          if (inLinks(step) && closed.compareAndSet(false, true)) {
            links.get().links().get(0).close("test");
          }
        };
    Node watched = nodes.node(closing);
    Node other = node(onDialer ? larger : smaller);
    links.set(watched.links);
    Node a = onDialer ? watched : other;
    Node b = onDialer ? other : watched;

    Peer peer = a.dial(b);
    await(() -> closed.get() && a.links.links().isEmpty() && b.links.links().isEmpty());

    assertThat(watched.links.bookedNodeLinks()).isZero();
    assertThat(peer.linkV24).isNull();
    a.redial(peer);
    await(() -> settled(peer) && oneLinkEach(a, b));
  }

  private static boolean inLinks(String method) {
    return StackWalker.getInstance()
        .walk(
            frames ->
                frames.anyMatch(
                    frame ->
                        frame.getClassName().equals(LinksV24.class.getName())
                            && frame.getMethodName().equals(method)));
  }
}
