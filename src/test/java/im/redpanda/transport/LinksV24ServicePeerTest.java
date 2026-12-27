package im.redpanda.transport;

import static im.redpanda.transport.LinkTestNodes.await;
import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.crypto.identity.IdentitySpeaker;
import im.redpanda.identity.KademliaId;
import im.redpanda.transport.LinkTestNodes.Node;
import im.redpanda.transport.LinkTestNodes.RawClient;
import im.redpanda.transport.LinkTestNodes.Settings24;
import im.redpanda.transport.v24.CommandV24;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** The peers the services see for the other side of protocol-24 links. */
class LinksV24ServicePeerTest {

  private final LinkTestNodes nodes = new LinkTestNodes();

  @AfterEach
  void tearDown() {
    nodes.close();
  }

  private static List<Peer> servicePeers(Node node) {
    return node.context.getPeerList().snapshot().stream()
        .filter(ServicePeerV24.class::isInstance)
        .toList();
  }

  private static Peer awaitServicePeer(Node node, Node other) {
    await(() -> node.links.servicePeers().node(other.speaker.fingerprint()).isPresent());
    return node.links.servicePeers().node(other.speaker.fingerprint()).orElseThrow();
  }

  @Test
  void aNodeHasOnePeerInTheListWhileItIsConnected() {
    Node a = nodes.node();
    Node b = nodes.node();
    Peer address = a.dial(b);
    LinkV24 dialed = a.awaitDialed(address);

    Peer peer = awaitServicePeer(a, b);
    awaitServicePeer(b, a);

    assertThat(servicePeers(a)).containsExactly(peer);
    assertThat(peer.getKademliaId()).isEqualTo(KademliaId.fromFingerprint(b.speaker.fingerprint()));
    assertThat(peer.getNodeId().hasKey()).isFalse();
    assertThat(peer.fingerprintOfNodeV24()).isEqualTo(b.speaker.fingerprint());
    assertThat(peer.getIp()).isEqualTo("127.0.0.1");
    assertThat(peer.getPort()).isZero();
    assertThat(peer.isConnected()).isTrue();
    assertThat(peer.isLightClient()).isFalse();
    assertThat(peer.connectedSince).isPositive();
    assertThat(peer.getSocketChannel()).isSameAs(dialed.channel());
    assertThat(peer.enqueueTimestamp((byte) 9, 1)).isFalse();
    // the address stays a peer of its own, without an identity
    assertThat(address.getNodeId()).isNull();

    new PeerJobs(a.context).runOnce();
    OutboundHandler outbound = new OutboundHandler(a.context);
    outbound.runOnce();
    assertThat(peer.isConnecting).isFalse();
    assertThat(peer.retries).isZero();
    assertThat(servicePeers(a)).containsExactly(peer);

    peer.disconnect("test");

    assertThat(peer.isConnected()).isFalse();
    assertThat(peer.enqueueCommand(CommandV24.PING.type())).isFalse();
    await(() -> servicePeers(a).isEmpty() && servicePeers(b).isEmpty());
  }

  @Test
  void aLightClientIsInNoPeerList() throws Exception {
    Node a = nodes.node();
    try (RawClient one = new RawClient(a.port);
        RawClient two = new RawClient(a.port)) {
      nodes.lightClient(one, List.of());
      LinkV24 first = a.awaitLink();
      // no traffic yet: nothing is attached, so no service sends to it
      assertThat(first.servicePeer()).isNull();
      nodes.lightClient(two, List.of(CommandV24.PING.type()));
      await(() -> a.established().size() == 2);
      LinkV24 second =
          a.established().stream().filter(link -> link != first).findFirst().orElseThrow();
      await(() -> second.servicePeer() != null);

      Peer peer = second.servicePeer();
      assertThat(peer).isSameAs(second.answerPeer());
      assertThat(peer.isLightClient()).isTrue();
      assertThat(peer.getNodeId()).isNull();
      assertThat(peer.fingerprintOfNodeV24()).isNull();
      assertThat(peer.isConnected()).isTrue();
      assertThat(a.context.getPeerList().size()).isZero();

      peer.disconnect("test");

      assertThat(two.closedByNode()).isTrue();
      assertThat(peer.isConnected()).isFalse();
      assertThat(first.isEstablished()).isTrue();
    }
  }

  @Test
  void aLinkThatIsClosedWhenItIsAttachedLeavesNoPeer() {
    Node a = nodes.node();
    Node b = nodes.node();
    Peer address = a.dial(b);
    LinkV24 dialed = a.awaitDialed(address);
    awaitServicePeer(a, b);

    dialed.close("test");
    a.links.attach(dialed);

    assertThat(servicePeers(a)).isEmpty();
    assertThat(a.links.servicePeers().node(b.speaker.fingerprint())).isEmpty();
  }

  /** The second accepted link of an identity replaces the first one, before it has traffic. */
  @Test
  void thePeerStaysWhileOneLinkReplacesAnother() {
    IdentitySpeaker identity = nodes.speakers.node().speaker();
    Settings24 shared = new Settings24();
    shared.identity = identity;
    Node a = nodes.node();
    Node first = nodes.node(shared);
    Node second = nodes.node(shared);
    first.dial(a);
    Peer peer = awaitServicePeer(a, first);
    LinkV24 older = a.awaitLink();

    second.dial(a);
    await(
        () ->
            a.established().size() == 1
                && a.established().get(0) != older
                && a.established().get(0).servicePeer() != null);

    assertThat(a.established().get(0).servicePeer()).isSameAs(peer);
    assertThat(servicePeers(a)).containsExactly(peer);
    assertThat(peer.isConnected()).isTrue();
  }

  /**
   * Two running nodes with one identity give a node with the larger fingerprint two links that both
   * stay: one it has dialled, one it has accepted.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void twoLinksToOneNodeShareOnePeerAndAnswerWhereAskedFrom(boolean closeTheCarryingFirst) {
    IdentitySpeaker one = nodes.speakers.node().speaker();
    IdentitySpeaker other = nodes.speakers.node().speaker();
    boolean ordered =
        Arrays.compareUnsigned(one.fingerprint().bytes(), other.fingerprint().bytes()) < 0;
    Settings24 larger = new Settings24();
    larger.identity = ordered ? other : one;
    Settings24 shared = new Settings24();
    shared.identity = ordered ? one : other;
    Node a = nodes.node(larger);
    Node first = nodes.node(shared);
    Node second = nodes.node(shared);
    List<String> answered = new CopyOnWriteArrayList<>();
    a.links
        .commands()
        .register(
            CommandV24.KADEMLIA_GET,
            null,
            request -> request.answer().enqueueFrame(CommandV24.JOB_ACK.type(), new byte[0]));
    first.links.commands().register(CommandV24.JOB_ACK, null, request -> answered.add("first"));
    second.links.commands().register(CommandV24.JOB_ACK, null, request -> answered.add("second"));

    a.dial(first);
    Peer peer = awaitServicePeer(a, first);
    LinkV24 older = a.awaitLink();
    second.dial(a);
    await(() -> a.established().size() == 2 && first.established().size() == 1);
    LinkV24 newer =
        a.established().stream().filter(link -> link != older).findFirst().orElseThrow();
    await(() -> newer.servicePeer() != null);

    assertThat(newer.servicePeer()).isSameAs(peer);
    assertThat(servicePeers(a)).containsExactly(peer);
    assertThat(peer.getSocketChannel()).isSameAs(newer.channel());

    // asked on the link that does not carry what the node starts
    assertThat(first.established().get(0).send(CommandV24.KADEMLIA_GET.type(), new byte[0]))
        .isTrue();
    await(() -> answered.equals(List.of("first")));

    LinkV24 closed = closeTheCarryingFirst ? newer : older;
    LinkV24 left = closeTheCarryingFirst ? older : newer;
    closed.close("test");
    await(() -> a.established().equals(List.of(left)));
    assertThat(servicePeers(a)).containsExactly(peer);
    assertThat(peer.isConnected()).isTrue();
    assertThat(peer.getSocketChannel()).isSameAs(left.channel());

    left.close("test");
    await(() -> servicePeers(a).isEmpty());
    assertThat(peer.isConnected()).isFalse();
  }
}
