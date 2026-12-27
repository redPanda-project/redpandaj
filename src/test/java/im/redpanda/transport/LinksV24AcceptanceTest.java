package im.redpanda.transport;

import static im.redpanda.transport.LinkTestNodes.L_H1;
import static im.redpanda.transport.LinkTestNodes.L_H2;
import static im.redpanda.transport.LinkTestNodes.await;
import static im.redpanda.transport.v24.FrameTypeV24.CLIENT_HELLO;
import static im.redpanda.transport.v24.FrameTypeV24.FINISHED;
import static im.redpanda.transport.v24.FrameTypeV24.SERVER_HELLO;
import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.crypto.SuiteId;
import im.redpanda.crypto.identity.IdentitySpeaker;
import im.redpanda.crypto.suite.Protocol24Suites;
import im.redpanda.crypto.suite.TestSuites;
import im.redpanda.transport.LinkTestNodes.Logged;
import im.redpanda.transport.LinkTestNodes.Node;
import im.redpanda.transport.LinkTestNodes.Settings24;
import im.redpanda.transport.LinksV24PolicyTest.Relay;
import im.redpanda.transport.v24.EstablishedV24;
import im.redpanda.transport.v24.HandshakeCodecV24;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.logging.log4j.Level;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Two nodes over real sockets: a suite and a frame type the other one does not know, a frame above
 * its limit, the deadline and a bundle of which only one of two keys signs.
 */
class LinksV24AcceptanceTest {

  private static final byte UNKNOWN_TYPE = (byte) 0xFE;

  private final LinkTestNodes nodes = new LinkTestNodes();
  private Relay relay;

  @AfterEach
  void tearDown() {
    if (relay != null) {
      relay.close();
    }
    nodes.close();
  }

  private Peer dialThroughRelay(Node from, Node to) {
    relay = new Relay(to.port);
    Peer peer = new Peer("127.0.0.1", relay.port());
    from.context.getPeerList().add(peer);
    from.redial(peer);
    return peer;
  }

  private static void awaitGone(Node from, Node to, Peer peer) {
    await(
        () ->
            !peer.isConnecting
                && peer.linkV24 == null
                && from.links.links().isEmpty()
                && to.links.links().isEmpty());
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void anUnknownSuiteOfTheOtherNodeIsSkipped(boolean dialerShipsIt) {
    Settings24 more = new Settings24();
    more.registry = TestSuites.withFakeKemLink(Protocol24Suites.registry());
    more.suites = new SuiteId[] {TestSuites.FAKE_SUITE_ID, L_H1};
    Node a = nodes.node(dialerShipsIt ? more : new Settings24());
    Node b = nodes.node(dialerShipsIt ? new Settings24() : more);

    Peer peer = a.dial(b);

    LinkV24 dialed = a.awaitDialed(peer);
    await(dialed::isEstablished);
    await(() -> b.established().size() == 1);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void anUnknownTypeBeforeTheFinishedCloses(boolean towardsAcceptor) {
    Node a = nodes.node();
    Node b = nodes.node();
    relay = new Relay(b.port);
    relay.change =
        (toAcceptor, frame, back) -> {
          if (toAcceptor != towardsAcceptor || frame[0] != FINISHED) {
            return frame;
          }
          byte[] unknown = HandshakeCodecV24.frame(UNKNOWN_TYPE, new byte[16]);
          byte[] both = new byte[unknown.length + frame.length];
          System.arraycopy(unknown, 0, both, 0, unknown.length);
          System.arraycopy(frame, 0, both, unknown.length, frame.length);
          return both;
        };
    try (Logged log = new Logged(Level.DEBUG, LinkV24.class)) {
      Peer peer = new Peer("127.0.0.1", relay.port());
      a.context.getPeerList().add(peer);
      a.redial(peer);

      awaitGone(a, b, peer);
      assertThat(log.messages).anyMatch(line -> line.endsWith("closed: UNEXPECTED_TYPE"));
    }
  }

  @Test
  void anUnknownTypeAfterTheFinishedIsSkipped() throws Exception {
    Node a = nodes.node();
    Node b = nodes.node();
    Peer peer = a.dial(b);
    LinkV24 dialed = a.awaitDialed(peer);
    await(dialed::isEstablished);
    LinkV24 accepted = b.awaitLink();
    await(() -> dialed.pongsReceived() == 1);

    send(dialed, UNKNOWN_TYPE);
    send(accepted, UNKNOWN_TYPE);
    nodes.advance(Duration.ofSeconds(2));
    a.links.tick();
    b.links.tick();

    // the pings behind the unknown frames are answered, so both links have read past them
    await(() -> dialed.pongsReceived() == 2 && accepted.pongsReceived() >= 1);
    assertThat(established(dialed).skipped()).isOne();
    assertThat(established(accepted).skipped()).isOne();
    assertThat(dialed.isEstablished() && accepted.isEstablished()).isTrue();
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void aHelloAboveTheLimitOfItsTypeClosesAtItsHeader(boolean towardsAcceptor) {
    AtomicInteger dialerKem = new AtomicInteger();
    AtomicInteger acceptorKem = new AtomicInteger();
    Settings24 dialing = new Settings24();
    dialing.onKem = dialerKem::incrementAndGet;
    Settings24 accepting = new Settings24();
    accepting.onKem = acceptorKem::incrementAndGet;
    Node a = nodes.node(dialing);
    Node b = nodes.node(accepting);
    relay = new Relay(b.port);
    byte hello = towardsAcceptor ? CLIENT_HELLO : SERVER_HELLO;
    relay.change =
        (toAcceptor, frame, back) ->
            frame[0] == hello ? HandshakeCodecV24.frame(hello, new byte[4097]) : frame;
    try (Logged log = new Logged(Level.DEBUG, LinkV24.class)) {
      Peer peer = new Peer("127.0.0.1", relay.port());
      a.context.getPeerList().add(peer);
      a.redial(peer);

      awaitGone(a, b, peer);
      assertThat(log.messages).anyMatch(line -> line.endsWith("closed: FRAME_TOO_LONG"));
    }
    // the dialer has made its key pair, and the node its encapsulation only for a hello it took
    assertThat(dialerKem).hasValue(1);
    assertThat(acceptorKem).hasValue(towardsAcceptor ? 0 : 1);
  }

  @Test
  void theDeadlineEndsAHandshakeOfTwoNodesOnBothSides() {
    Node a = nodes.node();
    Node b = nodes.node();
    relay = new Relay(b.port);
    // nothing of the node arrives at the dialer
    relay.change = (toAcceptor, frame, back) -> toAcceptor ? frame : new byte[0];
    Peer peer = new Peer("127.0.0.1", relay.port());
    a.context.getPeerList().add(peer);
    a.redial(peer);
    await(() -> !relay.toDialer(FINISHED).isEmpty());
    assertThat(b.halfOpen()).isOne();

    nodes.advance(Duration.ofSeconds(9));
    new PeerJobs(a.context).reapStaleHandshakes();
    b.links.tick();
    assertThat(a.links.links()).hasSize(1);
    assertThat(b.links.links()).hasSize(1);

    nodes.advance(Duration.ofSeconds(2));
    new PeerJobs(a.context).reapStaleHandshakes();
    b.links.tick();

    awaitGone(a, b, peer);
    assertThat(b.halfOpen()).isZero();
    assertThat(peer.retries).isOne();
  }

  /**
   * One of the two nodes signs with only one key of its bundle. The other one either holds the
   * bundle already or asks for it.
   */
  @ParameterizedTest
  @CsvSource({
    "0111, 0, true, true", "0111, 1, true, true", "0111, 0, false, true", "0111, 1, false, true",
    "0112, 0, true, true", "0112, 1, true, true", "0112, 0, false, true", "0112, 1, false, true",
    "0111, 0, true, false", "0111, 1, false, false", "0112, 1, true, false", "0112, 0, false, false"
  })
  void aBundleWithTwoKeysOfWhichOnlyOneSignsIsRefused(
      String suite, int member, boolean dialerSigns, boolean bundleKnown) throws Exception {
    SuiteId id = suite.equals("0111") ? L_H1 : L_H2;
    IdentitySpeaker identity = nodes.speakers.node().speaker();
    Settings24 signing = new Settings24();
    signing.suites = new SuiteId[] {id};
    signing.identity = nodes.speakers.withOneSignature(identity, member);
    Settings24 judging = new Settings24();
    judging.suites = new SuiteId[] {id};
    judging.bundles = nodes.speakers.verifier();
    if (bundleKnown) {
      judging.bundles.verify(identity.bundle().signedBundle());
    }
    Node a = nodes.node(dialerSigns ? signing : judging);
    Node b = nodes.node(dialerSigns ? judging : signing);

    try (Logged log = new Logged(Level.DEBUG, LinkV24.class)) {
      Peer peer = a.dial(b);

      awaitGone(a, b, peer);
      assertThat(log.messages).anyMatch(line -> line.endsWith("closed: SIGNATURE_INVALID"));
      // the side that signs has finished its part; a link that refuses is never established
      assertThat(peer.retries).isOne();
    }
  }

  private static EstablishedV24 established(LinkV24 link) throws ReflectiveOperationException {
    var field = LinkV24.class.getDeclaredField("established");
    field.setAccessible(true);
    return (EstablishedV24) field.get(link);
  }

  /** A traffic frame of this type, as the link itself would send one. */
  private static void send(LinkV24 link, byte type) throws Exception {
    var write = LinkV24.class.getDeclaredMethod("write", byte[].class);
    write.setAccessible(true);
    write.invoke(link, (Object) established(link).seal(type, new byte[8]));
  }
}
