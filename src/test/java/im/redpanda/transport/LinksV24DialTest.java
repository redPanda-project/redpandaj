package im.redpanda.transport;

import static im.redpanda.transport.LinkTestNodes.await;
import static im.redpanda.transport.LinkTestNodes.inLinkMethod;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import im.redpanda.crypto.identity.Fingerprint;
import im.redpanda.crypto.identity.IdentitySpeaker;
import im.redpanda.identity.NodeId;
import im.redpanda.transport.LinkTestNodes.Logged;
import im.redpanda.transport.LinkTestNodes.Node;
import im.redpanda.transport.LinkTestNodes.RawClient;
import im.redpanda.transport.LinkTestNodes.Settings24;
import im.redpanda.transport.v24.EstablishedV24;
import im.redpanda.transport.v24.FrameTypeV24;
import im.redpanda.transport.v24.HandshakeV24;
import im.redpanda.transport.v24.TestEnvironments;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.SocketTimeoutException;
import java.nio.channels.SocketChannel;
import java.security.GeneralSecurityException;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.logging.log4j.Level;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** When a dial has succeeded, and what ends it before that. */
class LinksV24DialTest {

  private final LinkTestNodes nodes = new LinkTestNodes();

  @AfterEach
  void tearDown() {
    nodes.close();
  }

  @Test
  void aDialThatTheOtherSideRefusesAtTheEndCountsAsFailed() {
    Settings24 refusing = new Settings24();
    refusing.bundles = nodes.speakers.verifier(algIds -> false);
    Node b = nodes.node(refusing);
    Node a = nodes.node();
    Peer peer = new Peer("127.0.0.1", b.port);
    a.context.getPeerList().add(peer);
    OutboundHandler outbound = new OutboundHandler(a.context);

    try (Logged log = new Logged(Level.INFO, LinkV24.class)) {
      for (int pass = 0; pass < 10 && a.context.getPeerList().snapshot().contains(peer); pass++) {
        outbound.runOnce();
        await(() -> !peer.isConnecting && peer.linkV24 == null && b.links.links().isEmpty());
      }
      assertThat(log.messages).isEmpty();
    }

    assertThat(a.context.getPeerList().snapshot()).doesNotContain(peer);
    assertThat(peer.retries).isEqualTo(5);
    assertThat(b.accepted).hasValue(5);
  }

  @Test
  void aDialSucceedsWithTheFirstTrafficFrameOfTheOtherSide() throws Exception {
    Node a = nodes.node();
    try (HandAcceptor other = new HandAcceptor();
        Logged log = new Logged(Level.INFO, LinkV24.class)) {
      Peer peer = other.dialledBy(a);
      EstablishedV24 session = other.handshake();
      LinkV24 link = peer.linkV24;

      // a peer of the list that the maintenance has not heard of for long
      peer.setLastPongReceived(System.currentTimeMillis() - 100_000);
      new PeerJobs(a.context).runOnce();
      // the one PING behind the Finished, held until the bundle was there, and nothing after it
      assertThat(other.held(session).kind()).isEqualTo(EstablishedV24.Kind.PING);
      nodes.advance(Duration.ofSeconds(2));
      a.links.tick();
      other.assertSilent();
      assertThat(link.state()).isEqualTo(LinkV24.State.HANDSHAKING);
      assertThat(link.peerFingerprint()).isEmpty();
      assertThat(peer.linkV24).isSameAs(link);
      assertThat(peer.isConnecting).isTrue();
      assertThat(peer.retries).isOne();
      assertThat(OutboundHandler.claimForDial(peer)).isFalse();
      assertThat(log.messages).isEmpty();

      other.client.send(session.seal(FrameTypeV24.PING, new byte[0]));

      assertThat(other.next(session).kind()).isEqualTo(EstablishedV24.Kind.PONG);
      assertThat(link.state()).isEqualTo(LinkV24.State.ESTABLISHED);
      assertThat(link.peerFingerprint()).contains(other.speakerFingerprint());
      assertThat(peer.isConnecting).isFalse();
      assertThat(peer.retries).isZero();
      assertThat(log.messages).hasSize(1).first().asString().contains("established");
    }
  }

  @Test
  void theDeadlineEndsADialThatGetsNoTrafficFrame() throws Exception {
    Node a = nodes.node();
    try (HandAcceptor other = new HandAcceptor()) {
      Peer peer = other.dialledBy(a);
      other.handshake();
      LinkV24 link = peer.linkV24;

      nodes.advance(Duration.ofSeconds(11));
      new PeerJobs(a.context).reapStaleHandshakes();

      assertThat(link.state()).isEqualTo(LinkV24.State.CLOSED);
      assertThat(other.client.closedByNode()).isTrue();
      assertThat(peer.linkV24).isNull();
      assertThat(peer.isConnecting).isFalse();
      assertThat(peer.retries).isOne();
    }
  }

  /** The deadline wins at the last moment, on the dialing and on the accepting side. */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void aLinkThatExpiresDuringItsLastStepIsNotEstablished(boolean onDialer) {
    AtomicReference<LinksV24> links = new AtomicReference<>();
    AtomicReference<LinkV24> expired = new AtomicReference<>();
    Settings24 expiring = new Settings24();
    expiring.onClock =
        () -> {
          if (inLinkMethod("establish") && expired.get() == null) {
            LinkV24 link = links.get().links().get(0);
            expired.set(link);
            assertThat(link.expire()).isTrue();
          }
        };
    Node a = nodes.node(onDialer ? expiring : new Settings24());
    Node b = nodes.node(onDialer ? new Settings24() : expiring);
    links.set((onDialer ? a : b).links);

    Peer peer = a.dial(b);

    await(() -> expired.get() != null && a.links.links().isEmpty() && b.links.links().isEmpty());
    assertThat(expired.get().state()).isEqualTo(LinkV24.State.CLOSED);
    assertThat(expired.get().peerFingerprint()).isEmpty();
    assertThat(peer.linkV24).isNull();
    assertThat(peer.isConnecting).isFalse();
    assertThat(b.halfOpen()).isZero();
    if (onDialer) {
      assertThat(peer.retries).isOne();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void aTickDuringTheLastStepDoesNotCloseTheNewLink(boolean onDialer) {
    AtomicReference<LinksV24> links = new AtomicReference<>();
    AtomicBoolean ticking = new AtomicBoolean();
    Settings24 ticked = new Settings24();
    ticked.onClock =
        () -> {
          if (inLinkMethod("establish") && ticking.compareAndSet(false, true)) {
            links.get().tick();
            ticking.set(false);
          }
        };
    Node a = nodes.node(onDialer ? ticked : new Settings24());
    Node b = nodes.node(onDialer ? new Settings24() : ticked);
    links.set((onDialer ? a : b).links);

    a.dial(b);
    LinkV24 dialed = a.awaitLink();
    LinkV24 accepted = b.awaitLink();

    await(() -> dialed.pingsReceived() == 1 && accepted.pongsReceived() == 1);
    assertThat(dialed.isEstablished()).isTrue();
    assertThat(accepted.isEstablished()).isTrue();
  }

  @Test
  void aLinkThatThePeerNoLongerHoldsLeavesThePeerAlone() throws Exception {
    Node a = nodes.node();
    try (HandAcceptor other = new HandAcceptor();
        SocketChannel unused = SocketChannel.open()) {
      Peer peer = other.dialledBy(a);
      EstablishedV24 session = other.handshake();
      LinkV24 old = peer.linkV24;
      LinkV24 newer = new LinkV24(a.links, unused, peer, peer.ip, peer.port);
      peer.linkV24 = newer;

      assertThat(other.held(session).kind()).isEqualTo(EstablishedV24.Kind.PING);
      other.client.send(session.seal(FrameTypeV24.PING, new byte[0]));
      assertThat(other.next(session).kind()).isEqualTo(EstablishedV24.Kind.PONG);
      assertThat(peer.retries).isOne();
      assertThat(peer.isConnecting).isTrue();

      old.close("test");
      assertThat(peer.linkV24).isSameAs(newer);
      assertThat(peer.isConnecting).isTrue();
    }
  }

  @Test
  void aDialThatCannotStartReleasesThePeer() {
    Node a = nodes.node();
    Peer peer = new Peer("127.0.0.1", 70_000);

    assertThat(OutboundHandler.connectTo(a.context, peer)).isFalse();

    assertThat(peer.isConnecting).isFalse();
    assertThat(peer.linkV24).isNull();
    assertThat(a.links.links()).isEmpty();
  }

  @Test
  void aDialWhosePeerWasDisconnectedSinceTheClaimEnds() {
    Node a = nodes.node();
    Node b = nodes.node();
    Peer peer = new Peer("127.0.0.1", b.port);
    assertThat(OutboundHandler.claimForDial(peer)).isTrue();
    peer.disconnect("test");

    assertThat(a.links.dial(peer)).isFalse();

    assertThat(peer.linkV24).isNull();
    assertThat(a.links.links()).isEmpty();
  }

  @Test
  void aDialWhoseLinkClosedBeforeThePeerHeldItReleasesThePeer() throws Exception {
    Node a = nodes.node();
    Node b = nodes.node();
    Peer peer = new Peer("127.0.0.1", b.port);
    a.context.getPeerList().add(peer);
    assertThat(OutboundHandler.claimForDial(peer)).isTrue();
    AtomicBoolean dialed = new AtomicBoolean(true);
    Thread dialing = new Thread(() -> dialed.set(a.links.dial(peer)));
    peer.writeBufferLock.lock();
    try {
      dialing.start();
      await(() -> a.links.links().size() == 1 && peer.writeBufferLock.hasQueuedThread(dialing));
      nodes.advance(Duration.ofSeconds(11));
      a.links.tick();
    } finally {
      peer.writeBufferLock.unlock();
    }
    dialing.join(20_000);

    assertThat(dialed).isFalse();
    assertThat(peer.linkV24).isNull();
    assertThat(peer.isConnecting).isFalse();
    assertThat(OutboundHandler.claimForDial(peer)).isTrue();
  }

  @Test
  void aDialThatPassedReadyBeforeTheStopIsEndedToo() {
    Node a = nodes.node();
    Node b = nodes.node();
    Peer peer = new Peer("127.0.0.1", b.port);
    assertThat(OutboundHandler.claimForDial(peer)).isTrue();
    a.links.stop();

    assertThat(a.links.dial(peer)).isFalse();

    assertThat(peer.linkV24).isNull();
    assertThat(peer.isConnecting).isFalse();
    assertThat(a.links.links()).isEmpty();
  }

  @Test
  void theConnectionPointForgetsItsFailuresOnceTheDialSucceeded() {
    Node a = nodes.node();
    Node b = nodes.node();
    NodeId id = new NodeId();
    im.redpanda.routing.graph.Node known = new im.redpanda.routing.graph.Node(a.context, id);
    known.addConnectionPoint("127.0.0.1", b.port);
    Peer peer = new Peer("127.0.0.1", b.port);
    peer.setNodeId(id);
    a.context.getPeerList().add(peer);

    a.redial(peer);
    LinkV24 link = a.awaitDialed(peer);
    // counted after the hand-over is complete
    await(() -> link.pingsReceived() == 1);

    // the next failure would be the first one again
    assertThat(known.incrRetry("127.0.0.1", b.port)).isOne();
  }

  /** The accepting side of one dial, by hand. */
  private final class HandAcceptor implements AutoCloseable {
    private final ServerSocket server = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"));
    private final IdentitySpeaker speaker = nodes.speakers.node().speaker();
    RawClient client;

    private HandAcceptor() throws IOException {}

    Peer dialledBy(Node node) throws IOException {
      Peer peer = new Peer("127.0.0.1", server.getLocalPort());
      node.context.getPeerList().add(peer);
      node.redial(peer);
      client = new RawClient(server.accept());
      return peer;
    }

    Fingerprint speakerFingerprint() {
      return speaker.fingerprint();
    }

    /** The whole handshake; this side sends nothing afterwards. */
    EstablishedV24 handshake() throws IOException, GeneralSecurityException {
      HandshakeV24 handshake =
          HandshakeV24.acceptor(
              TestEnvironments.environment(
                  nodes.speakers.verifier(), () -> new byte[32], () -> {}, LinkTestNodes.L_H1),
              speaker);
      while (handshake.established().isEmpty()) {
        for (byte[] frame :
            handshake.receive(client.next(handshake::accepts, handshake::minimumLength))) {
          client.send(frame);
        }
      }
      return handshake.established().orElseThrow();
    }

    /** The next frame that arrived before this side was done. */
    EstablishedV24.Received held(EstablishedV24 session) throws GeneralSecurityException {
      return session.receive(session.nextEarly().orElseThrow());
    }

    EstablishedV24.Received next(EstablishedV24 session)
        throws IOException, GeneralSecurityException {
      return session.receive(client.next(session::accepts, session.minimumLength()));
    }

    /** The node sends nothing for a while. */
    void assertSilent() throws IOException {
      client.socket.setSoTimeout(500);
      assertThatThrownBy(() -> client.socket.getInputStream().read())
          .isInstanceOf(SocketTimeoutException.class);
      client.socket.setSoTimeout(20_000);
    }

    @Override
    public void close() throws IOException {
      if (client != null) {
        client.close();
      }
      server.close();
    }
  }
}
