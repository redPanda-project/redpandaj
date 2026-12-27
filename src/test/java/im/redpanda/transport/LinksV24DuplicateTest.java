package im.redpanda.transport;

import static im.redpanda.transport.LinkTestNodes.await;
import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.crypto.identity.IdentitySpeaker;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.crypt.SecureRandoms;
import im.redpanda.ops.Settings;
import im.redpanda.transport.LinkTestNodes.Logged;
import im.redpanda.transport.LinkTestNodes.Node;
import im.redpanda.transport.LinkTestNodes.Settings24;
import java.io.IOException;
import java.net.ServerSocket;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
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
    Node node = nodes.node(settings);
    // these tests give the nodes the addresses to dial themselves
    node.links.peerLists().learnsInboundAddresses = false;
    return node;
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

  /**
   * Freezes the relay once both ends of the connection through it have their answer, so that none
   * is under way.
   */
  private static void freeze(TestRelay relay, LinkV24 one, LinkV24 other) {
    await(() -> one.pongsReceived() > 0 && other.pongsReceived() > 0);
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
      // which of the two dials it is depends on which was authenticated first
      assertThat(a.established().get(0).isDialer())
          .as("round %s", round)
          .isNotEqualTo(b.established().get(0).isDialer());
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
  void theFirstLinkStaysWhicheverNodeDials(boolean smallerFirst) {
    Node a = node(smaller);
    Node b = node(larger);
    Node first = smallerFirst ? a : b;
    Node second = smallerFirst ? b : a;
    Peer firstPeer = first.dial(second);
    await(() -> settled(firstPeer) && oneLinkEach(a, b));
    LinkV24 link = first.established().get(0);

    Peer secondPeer = second.dial(first);

    await(() -> first.accepted.get() == 1 && settled(secondPeer) && oneLinkEach(a, b));
    assertThat(first.established()).containsExactly(link);
    assertThat(secondPeer.linkV24).isNull();
    assertAlive(a, b);
    assertNothingToDial(first, firstPeer);
    assertNothingToDial(second, secondPeer);
  }

  /** Holds the first link a node accepts just before it is established. */
  private static final class Hold {
    private final CountDownLatch arrived = new CountDownLatch(1);
    private final CountDownLatch release = new CountDownLatch(1);

    void onClock() {
      if (!Thread.currentThread().getName().startsWith("link24-worker")
          || !LinkTestNodes.inLinkMethod("establish")
          || arrived.getCount() == 0) {
        return;
      }
      arrived.countDown();
      try {
        assertThat(release.await(10, TimeUnit.SECONDS)).isTrue();
      } catch (InterruptedException e) {
        throw new IllegalStateException(e);
      }
    }
  }

  private Node heldNode(IdentitySpeaker identity, Hold hold) {
    Settings24 settings = new Settings24();
    settings.identity = identity;
    settings.onClock = hold::onClock;
    return nodes.node(settings);
  }

  /**
   * The first dial is authenticated on the dialer and not yet established when the other node dials
   * back, so both connections come to be.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void theSmallerNodeKeepsItsOwnWhenBothDialsWereUnderWay(boolean smallerFirst) {
    Hold hold = new Hold();
    Node a = smallerFirst ? node(smaller) : heldNode(smaller, hold);
    Node b = smallerFirst ? heldNode(larger, hold) : node(larger);
    Node first = smallerFirst ? a : b;
    Node second = smallerFirst ? b : a;
    Peer firstPeer = first.dial(second);
    await(() -> hold.arrived.getCount() == 0);

    Peer secondPeer = second.dial(first);
    await(() -> settled(secondPeer) && first.established().size() == 1);
    hold.release.countDown();

    await(() -> settled(firstPeer) && oneLinkEach(a, b) && a.established().get(0).isDialer());
    assertThat(b.established().get(0).isDialer()).isFalse();
    assertAlive(a, b);
    assertNothingToDial(a, smallerFirst ? firstPeer : secondPeer);
    assertNothingToDial(b, smallerFirst ? secondPeer : firstPeer);
  }

  @Test
  void aDialThatIsUnderWayRefusesASecondOneBeforeItShowsItsIdentity() throws Exception {
    Hold hold = new Hold();
    Node a = node(smaller);
    Node b = heldNode(larger, hold);
    TestRelay relay = relayTo(b);
    Peer direct = a.dial(b);
    await(() -> hold.arrived.getCount() == 0);
    // whether the peer still holds the link when the attempt counted for it is taken back
    List<Boolean> heldAtTakeBack = new CopyOnWriteArrayList<>();
    Peer relayed =
        new Peer("127.0.0.1", relay.port()) {
          @Override
          public KademliaId getKademliaId() {
            if (StackWalker.getInstance()
                .walk(
                    frames ->
                        frames.anyMatch(
                            frame -> frame.getMethodName().equals("takeBackDialAttempt")))) {
              heldAtTakeBack.add(linkV24 != null);
            }
            return super.getKademliaId();
          }
        };
    a.context.getPeerList().add(relayed);

    a.redial(relayed);

    await(() -> settled(relayed) && relayed.linkV24 == null && b.links.links().size() == 1);
    // the second flight has not reached the node, and no attempt stays counted
    assertThat(b.established()).isEmpty();
    assertThat(direct.linkV24.state()).isEqualTo(LinkV24.State.HANDSHAKING);
    assertThat(a.links.bookedNodeLinks()).isOne();
    assertThat(heldAtTakeBack).containsExactly(true);
    // nor is the other address dialled again while the first dial is under way
    assertNothingToDial(a, relayed);
    hold.release.countDown();
    await(() -> settled(direct) && oneLinkEach(a, b));
  }

  /** A third party that only forwards bytes offers a second way to a node that is linked. */
  @Test
  void aRelayCannotDisplaceTheLinkTheOtherNodeHasDialled() throws Exception {
    Node a = node(smaller);
    Node b = node(larger);
    Peer honest = b.dial(a);
    await(() -> settled(honest) && oneLinkEach(a, b));
    LinkV24 link = a.established().get(0);
    Peer relayed = peerAt(a, relayTo(b).port());

    new OutboundHandler(a.context).runOnce();

    await(() -> b.accepted.get() == 1 && settled(relayed) && oneLinkEach(a, b));
    assertThat(a.established()).containsExactly(link);
    assertThat(relayed.linkV24).isNull();
    assertThat(relayed.retries).isZero();
    assertAlive(a, b);
    assertNothingToDial(a, relayed);
  }

  @Test
  void aNodeWhoseOnlyLinkIsDeadIsDialledAgain() throws Exception {
    Node a = node(smaller);
    Node b = node(larger);
    TestRelay relay = relayTo(a);
    Peer old = peerAt(b, relay.port());
    b.redial(old);
    await(() -> settled(old) && oneLinkEach(a, b));
    LinkV24 stale = a.established().get(0);
    Peer direct = a.dial(b);
    await(() -> b.accepted.get() == 1 && settled(direct) && direct.linkV24 == null);
    freeze(relay, stale);
    assertNothingToDial(a, direct);

    nodes.advance(Duration.ofSeconds(6));
    new OutboundHandler(a.context).runOnce();

    await(() -> settled(direct) && direct.linkV24 != null && a.established().size() == 1);
    assertThat(a.established().get(0).isDialer()).isTrue();
    assertThat(b.accepted).hasValue(2);
  }

  private static int closedPort() throws IOException {
    try (ServerSocket socket = new ServerSocket(0)) {
      return socket.getLocalPort();
    }
  }

  /** Only one side knows an address, and the dead link is the one it has dialled itself. */
  @Test
  void aDeadDialledLinkIsDialledAgainAtOnce() throws Exception {
    Node a = node(smaller);
    Node b = node(larger);
    TestRelay relay = relayTo(b);
    Peer peer = peerAt(a, relay.port());
    a.redial(peer);
    await(() -> settled(peer) && oneLinkEach(a, b));
    LinkV24 stale = a.established().get(0);
    freeze(relay, stale);
    // silent for a moment only: the link stays, also when the pass goes on to another address
    Peer unanswered = peerAt(a, closedPort());
    new OutboundHandler(a.context).runOnce();
    assertThat(peer.linkV24).isSameAs(stale);
    await(() -> !unanswered.isConnecting);
    a.context.getPeerList().removeExact(unanswered);

    nodes.advance(Duration.ofSeconds(6));
    new OutboundHandler(a.context).runOnce();

    assertThat(stale.state()).isEqualTo(LinkV24.State.CLOSED);
    await(() -> settled(peer) && peer.linkV24 != null && a.established().size() == 1);
    assertThat(b.accepted).hasValue(2);
    assertThat(peer.retries).isZero();
  }

  /**
   * Two losses in a row: each side has dialled a link that is dead by now. Whichever side comes
   * first brings them back.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void twoNodesWithADeadDialledLinkEachAreBackAtOnce(boolean smallerFirst) throws Exception {
    Node a = node(smaller);
    Node b = node(larger);
    TestRelay toA = relayTo(a);
    Peer atB = peerAt(b, toA.port());
    b.redial(atB);
    await(() -> settled(atB) && oneLinkEach(a, b));
    freeze(toA, atB.linkV24, a.established().get(0));
    nodes.advance(Duration.ofSeconds(6));
    TestRelay toB = relayTo(b);
    Peer atA = peerAt(a, toB.port());
    a.redial(atA);
    await(() -> settled(atA) && atA.linkV24 != null && a.established().size() == 1);
    await(() -> b.established().size() == 2);
    LinkV24 newAtB =
        b.established().stream().filter(link -> !link.isDialer()).findFirst().orElseThrow();
    freeze(toB, atA.linkV24, newAtB);
    nodes.advance(Duration.ofSeconds(6));
    assertThat(a.links.isAliveTo(larger.fingerprint())).isFalse();
    assertThat(b.links.isAliveTo(smaller.fingerprint())).isFalse();

    Node first = smallerFirst ? a : b;
    Peer peer = smallerFirst ? atA : atB;
    LinkV24 stale = peer.linkV24;
    new OutboundHandler(first.context).runOnce();

    assertThat(stale.state()).isEqualTo(LinkV24.State.CLOSED);
    await(
        () ->
            settled(peer)
                && a.links.isAliveTo(larger.fingerprint())
                && b.links.isAliveTo(smaller.fingerprint()));
    assertThat(peer.linkV24).isNotNull();
    assertThat(peer.retries).isZero();
  }

  /** The only address the other side has of a node is the one it learned from its connection. */
  @Test
  void aDeadLinkIsReplacedOverALearnedAddress() throws Exception {
    Node a = node(smaller);
    Node b = node(larger);
    b.links.peerLists().learnsInboundAddresses = true;
    TestRelay relay = relayTo(b);
    Peer peer = peerAt(a, relay.port());
    a.redial(peer);
    await(() -> settled(peer) && oneLinkEach(a, b));
    await(() -> b.context.getPeerList().getByAddress("127.0.0.1", a.port) != null);
    Peer learned = b.context.getPeerList().getByAddress("127.0.0.1", a.port);
    LinkV24 stale = a.established().get(0);
    // both ends, so that nothing under way makes one of them fresh again
    freeze(relay, stale, b.established().get(0));
    nodes.advance(Duration.ofSeconds(6));

    new OutboundHandler(b.context).runOnce();

    await(() -> settled(learned) && learned.linkV24 != null);
    await(
        () -> a.links.isAliveTo(larger.fingerprint()) && b.links.isAliveTo(smaller.fingerprint()));
    assertThat(stale.state()).isEqualTo(LinkV24.State.CLOSED);
    assertThat(learned.fingerprintV24).isEqualTo(smaller.fingerprint());
    assertNothingToDial(a, peer);
    assertNothingToDial(b, learned);
  }

  @Test
  void aNodeLinkedByItsOwnDialCountsAsAConnection() {
    Node a = node(smaller);
    Node b = node(larger);
    Node c = nodes.node();
    Peer toA = b.dial(a);
    await(() -> settled(toA) && oneLinkEach(a, b));
    Peer toB = a.dial(b);
    await(() -> b.accepted.get() == 1 && settled(toB) && toB.linkV24 == null);
    Peer toC = peerAt(a, c.port);
    int minimum = Settings.MIN_CONNECTIONS;
    Settings.MIN_CONNECTIONS = 1;
    try {
      new OutboundHandler(a.context).runOnce();
    } finally {
      Settings.MIN_CONNECTIONS = minimum;
    }
    assertThat(toC.isConnecting).isFalse();
    assertThat(toC.retries).isZero();
  }

  /**
   * Lets time pass while the established links of a node stay alive. Each step is longer than a
   * link takes to count as dead. The next one is taken only when every link has opened a frame
   * after it: bytes merely taken up from the socket do not keep a link from being closed.
   */
  private void pass(Node node, Duration time) {
    for (long left = time.toSeconds(); left > 0; left -= 40) {
      List<LinkV24> links = node.established();
      assertThat(links).isNotEmpty();
      nodes.advance(Duration.ofSeconds(Math.min(40, left)));
      long stepped = node.links.nanoTime();
      node.links.tick();
      await(
          () ->
              links.stream()
                  .allMatch(link -> !link.isEstablished() || link.lastFrameNanos() - stepped >= 0));
      assertThat(links).allMatch(LinkV24::isEstablished);
    }
  }

  @Test
  void anAddressIsDialledAgainAnHourAfterItsNodeWasFoundThere() throws Exception {
    Node a = node(smaller);
    Node b = node(larger);
    Node c = nodes.node();
    Node d = nodes.node();
    TestRelay address = relayTo(b);
    Peer direct = a.dial(b);
    await(() -> settled(direct) && oneLinkEach(a, b));
    Peer other = peerAt(a, address.port());
    a.redial(other);
    await(() -> b.accepted.get() == 2 && settled(other) && other.linkV24 == null);

    pass(a, Duration.ofMinutes(61));
    new OutboundHandler(a.context).runOnce();
    // the same node is still there: refused again, and left alone for another hour
    await(() -> b.accepted.get() == 3 && settled(other) && other.linkV24 == null);
    assertNothingToDial(a, direct, other);

    pass(a, Duration.ofMinutes(59));
    Peer third = peerAt(a, d.port);
    int minimum = Settings.MIN_CONNECTIONS;
    Settings.MIN_CONNECTIONS = 2;
    try {
      // the address whose link was made two hours ago is still the one node with the other
      new OutboundHandler(a.context).runOnce();
      await(() -> d.accepted.get() == 1 && settled(third));
    } finally {
      Settings.MIN_CONNECTIONS = minimum;
    }
    assertThat(b.accepted).hasValue(3);

    address.retarget(c.port);
    pass(a, Duration.ofMinutes(2));
    new OutboundHandler(a.context).runOnce();

    await(() -> c.accepted.get() == 1 && settled(other) && other.linkV24 != null);
    assertThat(other.fingerprintV24).isEqualTo(c.speaker.fingerprint());
  }

  /** One of two nodes with one identity dials and pushes the link of the other out. */
  private void takeOver(Node node, Node twin, Peer peer, Peer previous) {
    List<LinkV24> before = node.established();
    twin.redial(peer);
    await(
        () ->
            settled(peer)
                && peer.linkV24 != null
                && previous.linkV24 == null
                && node.links.links().size() == 1
                && node.established().size() == 1
                && !before.contains(node.established().get(0))
                // no frame under way that would make this link fresh after a move of the clock
                && node.established().get(0).pongsReceived() > 0);
  }

  @Test
  void twoRunningNodesWithOneIdentityAreWarnedAboutOnceAMinute() {
    Node node = node(smaller);
    Node one = node(larger);
    Node two = node(larger);
    Peer first = one.dial(node);
    await(() -> settled(first) && node.established().size() == 1);
    Peer second = peerAt(two, node.port);
    int[] turns = {0};
    Runnable turn =
        () -> {
          if (turns[0]++ % 2 == 0) {
            takeOver(node, two, second, first);
          } else {
            takeOver(node, one, first, second);
          }
        };
    try (Logged log = new Logged(Level.WARN, LinksV24.class)) {
      turn.run();
      turn.run();
      pass(node, Duration.ofSeconds(61));
      // the third replacement, but not within a minute of the first
      turn.run();
      turn.run();
      assertThat(log.messages).isEmpty();
      turn.run();
      assertThat(log.messages)
          .containsExactly(
              "protocol 24: connections of the node "
                  + larger.fingerprint()
                  + " keep replacing each other; two running nodes may use one identity");
      turn.run();
      turn.run();
      assertThat(log.messages).hasSize(1);
      pass(node, Duration.ofSeconds(61));
      turn.run();
      turn.run();
      turn.run();
      assertThat(log.messages).hasSize(2);
    }
  }

  /**
   * A connection that replaces a dead one is the way back after a restart and no sign of a twin.
   */
  @Test
  void replacingDeadLinksIsNotWarnedAbout() {
    Node node = node(smaller);
    Node one = node(larger);
    Node two = node(larger);
    Peer first = one.dial(node);
    await(
        () ->
            settled(first)
                && node.established().size() == 1
                && node.established().get(0).pongsReceived() > 0);
    Peer second = peerAt(two, node.port);
    try (Logged log = new Logged(Level.WARN, LinksV24.class)) {
      for (int i = 0; i < 2; i++) {
        nodes.advance(Duration.ofSeconds(6));
        takeOver(node, two, second, first);
        nodes.advance(Duration.ofSeconds(6));
        takeOver(node, one, first, second);
      }
      assertThat(log.messages).isEmpty();
    }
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

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void theAcceptorClosesTheOlderOfTwoConnectionsFromOneNode(boolean fromTheLarger)
      throws Exception {
    Node a = node(fromTheLarger ? smaller : larger);
    Node before = node(fromTheLarger ? larger : smaller);
    TestRelay relay = relayTo(a);
    Peer old = peerAt(before, relay.port());
    before.redial(old);
    await(() -> settled(old) && oneLinkEach(a, before));
    LinkV24 older = a.established().get(0);
    relay.freeze();

    Node restarted = node(fromTheLarger ? larger : smaller);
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

    // the worker may still be on its way out of the books
    await(() -> watched.links.bookedNodeLinks() == 0);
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
