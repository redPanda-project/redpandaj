package im.redpanda.transport;

import static im.redpanda.transport.LinkTestNodes.await;
import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.crypto.identity.Fingerprint;
import im.redpanda.ops.Settings;
import im.redpanda.transport.LinkTestNodes.Node;
import im.redpanda.transport.LinkTestNodes.RawClient;
import im.redpanda.transport.v24.EstablishedV24;
import java.io.IOException;
import java.nio.channels.SelectionKey;
import java.nio.channels.SocketChannel;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** The choice of neighbours between running nodes. */
class LinksV24NeighboursTest {

  private final LinkTestNodes nodes = new LinkTestNodes();
  private final int budget = Settings.MAX_INBOUND_CONNECTIONS_V24;
  private final List<AutoCloseable> open = new ArrayList<>();

  @AfterEach
  void tearDown() throws Exception {
    Settings.MAX_INBOUND_CONNECTIONS_V24 = budget;
    for (AutoCloseable one : open) {
      one.close();
    }
    nodes.close();
  }

  /** A node which the others know of by the addresses the test gives them only. */
  private Node node() {
    Node node = nodes.node();
    node.links.peerLists().learnsInboundAddresses = false;
    return node;
  }

  private static void knows(Node node, Node other) {
    node.context.getPeerList().add(new Peer("127.0.0.1", other.port));
  }

  private static void pass(Node node) {
    new OutboundHandler(node.context).runOnce();
    await(() -> node.context.getPeerList().snapshot().stream().noneMatch(p -> p.isConnecting));
  }

  private static boolean linked(Node a, Node b) {
    return a.links.isAliveTo(b.speaker.fingerprint()) && b.links.isAliveTo(a.speaker.fingerprint());
  }

  private static List<LinkV24> dialled(Node node) {
    return node.established().stream().filter(LinkV24::isDialer).toList();
  }

  /**
   * Lets time pass while the links stay alive. Each step is shorter than a link may be silent; the
   * next one is taken only when every link has opened a frame after it.
   */
  private void minutes(int minutes, Node... running) {
    for (int left = minutes * 60; left > 0; left -= 40) {
      nodes.advance(Duration.ofSeconds(Math.min(40, left)));
      long stepped = running[0].links.nanoTime();
      for (Node node : running) {
        node.links.tick();
      }
      for (Node node : running) {
        await(
            () ->
                node.established().stream().allMatch(link -> link.lastFrameNanos() - stepped >= 0));
      }
    }
  }

  /**
   * Gives the node addresses of further nodes, all nearer to it than {@code other} but in the same
   * halving of the distance, which so take its near places. Returns those nodes.
   */
  private static List<Fingerprint> crowdOut(Node node, Node other) {
    byte[] mine = node.speaker.fingerprint().bytes();
    byte[] theirs = other.speaker.fingerprint().bytes();
    int differ = 0;
    while (mine[differ] == theirs[differ]) {
      differ++;
    }
    List<Fingerprint> further = new ArrayList<>();
    for (int i = 0; i < 30; i++) {
      byte[] fake = mine.clone();
      fake[differ] = theirs[differ];
      for (int j = differ + 1; j < 20; j++) {
        fake[j] = (byte) (mine[j] ^ (j == 19 ? i + 1 : 0));
      }
      further.add(new Fingerprint(fake));
      // nothing listens there
      Peer peer = new Peer("127.0.0.1", 1 + i);
      peer.authenticatedV24(further.get(i), node.links.nanoTime());
      node.context.getPeerList().add(peer);
    }
    return further;
  }

  /** A choice and a closing as of a node which also has links to all of {@code others}. */
  private static void chooseAmongManyLinks(Node node, List<Fingerprint> others) {
    Map<Fingerprint, String> linked = new HashMap<>(node.links.linkedNodes());
    others.forEach(other -> linked.put(other, "127.0.0.1"));
    node.links
        .neighbors()
        .choose(
            node.speaker.fingerprint(),
            node.context.getPeerList().snapshot(),
            linked,
            node.links.dialledNodes().size());
    node.links.closeOneUnwanted();
  }

  @Test
  void aSmallMeshInOneAddressRangeStaysFullyLinked() {
    nodes.freezeClock();
    Node[] mesh = {node(), node(), node(), node(), node()};
    for (int i = 0; i < mesh.length; i++) {
      for (int j = i + 1; j < mesh.length; j++) {
        knows(mesh[i], mesh[j]);
      }
    }
    for (Node node : mesh) {
      pass(node);
    }
    for (Node a : mesh) {
      await(() -> a.established().size() == mesh.length - 1);
    }

    for (Node node : mesh) {
      pass(node);
    }
    minutes(11, mesh);
    for (Node node : mesh) {
      pass(node);
    }

    for (Node a : mesh) {
      for (Node b : mesh) {
        assertThat(a == b || linked(a, b)).isTrue();
      }
    }
  }

  @Test
  void twoNodesDoNotDialAndCloseEachOtherInTurn() {
    nodes.freezeClock();
    Node a = node();
    Node b = node();
    knows(a, b);
    pass(a);
    await(() -> linked(a, b));
    List<Fingerprint> others = crowdOut(a, b);

    chooseAmongManyLinks(a, others);
    assertThat(linked(a, b)).isTrue();
    minutes(10, a, b);
    chooseAmongManyLinks(a, others);
    await(() -> a.established().isEmpty() && b.established().isEmpty());

    // b wants a and dials; a does not want b, but does not close what it has not dialled
    knows(b, a);
    pass(b);
    await(() -> linked(a, b));
    LinkV24 link = b.awaitLink();
    chooseAmongManyLinks(a, others);
    minutes(11, a, b);
    chooseAmongManyLinks(a, others);
    pass(b);

    assertThat(dialled(a)).isEmpty();
    assertThat(link.isEstablished()).isTrue();
  }

  @Test
  void theOutboundRoundClosesALinkThatWasNotWantedForTenMinutes() {
    nodes.freezeClock();
    Node a = node();
    // more links than a small mesh has
    Node[] all = new Node[22];
    all[0] = a;
    for (int i = 1; i < all.length; i++) {
      all[i] = node();
      knows(a, all[i]);
    }
    for (int round = 0; round < 3; round++) {
      pass(a);
    }
    await(() -> a.established().size() == 21);
    crowdOut(a, all[1]);

    pass(a);
    assertThat(a.established()).hasSize(21);
    minutes(10, all);
    pass(a);

    await(() -> a.established().size() == 20);
  }

  @Test
  void theSeedsAreAddedAgainAfterSixHours() {
    Node a = node();
    Node seed = node();
    for (int port = 1; port <= 5; port++) {
      a.context.getPeerList().add(new Peer("127.0.0.1", port));
    }
    String[] known = Settings.knownNodes;
    Settings.knownNodes = new String[] {"127.0.0.1:" + seed.port};
    try {
      OutboundHandler outbound = new OutboundHandler(a.context);
      outbound.round();
      assertThat(a.context.getPeerList().getByAddress("127.0.0.1", seed.port)).isNull();

      outbound.startedAt -= Duration.ofHours(6).toMillis();
      outbound.round();

      assertThat(a.context.getPeerList().getByAddress("127.0.0.1", seed.port)).isNotNull();
    } finally {
      Settings.knownNodes = known;
    }
  }

  @Test
  void anAddressKeptWithoutRetriesLeftIsDialledOnceAMinute() {
    nodes.freezeClock();
    Node a = node();
    // nothing listens there
    Peer peer = new Peer("127.0.0.1", 1);
    peer.retries = 11;
    peer.linkedV24(a.links.nanoTime());
    a.context.getPeerList().add(peer);

    pass(a);
    pass(a);
    assertThat(peer.retries).isEqualTo(12);

    nodes.advance(Duration.ofMinutes(1));
    pass(a);
    assertThat(peer.retries).isEqualTo(13);
  }

  @Test
  void anUnwantedNodeGivesWayToANewConnectionBeforeALightClientDoes() throws Exception {
    Node a = node();
    Node b = node();
    b.dial(a);
    LinkV24 nodeLink = a.awaitLink();
    RawClient client = lightClient(a);
    crowdOut(a, b);
    pass(a);
    fillTheBudget(a);

    lightClient(a);

    await(() -> nodeLink.state() == LinkV24.State.CLOSED);
    assertThat(a.established()).hasSize(2).allMatch(LinkV24::isLightClient);
  }

  @Test
  void aWantedNodeGivesWayLast() throws Exception {
    Node a = node();
    Node b = node();
    Node c = node();
    b.dial(a);
    a.awaitLink();
    c.dial(a);
    await(() -> a.established().size() == 2);
    // from another address, so that the two nodes are the larger group
    RawClient client = lightClient(a, "127.0.0.2");
    pass(a);
    fillTheBudget(a);

    lightClient(a);

    assertThat(client.closedByNode()).isTrue();
    assertThat(linked(a, b)).isTrue();
    assertThat(linked(a, c)).isTrue();
  }

  private RawClient lightClient(Node node) throws Exception {
    return lightClient(node, null);
  }

  private RawClient lightClient(Node node, String from) throws Exception {
    RawClient client = new RawClient(node.port, 0, from);
    open.add(client);
    EstablishedV24 session = nodes.lightClient(client, List.of());
    // the node sends its first PING once it has established the link
    session.receive(client.next(session::accepts, session.minimumLength()));
    return client;
  }

  private void fillTheBudget(Node node) throws IOException {
    // a small budget, so that few idle sockets fill it
    Settings.MAX_INBOUND_CONNECTIONS_V24 = 32;
    while (node.handler.selector.keys().stream().filter(SelectionKey::isValid).count()
        < Settings.MAX_INBOUND_CONNECTIONS_V24) {
      SocketChannel idle = SocketChannel.open();
      open.add(idle);
      idle.configureBlocking(false);
      idle.register(node.handler.selector, 0);
    }
  }
}
