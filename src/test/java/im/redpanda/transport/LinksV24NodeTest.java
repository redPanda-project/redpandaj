package im.redpanda.transport;

import static im.redpanda.transport.LinkTestNodes.await;
import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.identity.NodeId;
import im.redpanda.ops.Settings;
import im.redpanda.transport.LinkTestNodes.Node;
import im.redpanda.transport.LinkTestNodes.RawClient;
import im.redpanda.transport.v24.EstablishedV24;
import java.io.IOException;
import java.nio.channels.SelectionKey;
import java.nio.channels.SocketChannel;
import java.security.GeneralSecurityException;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** How the rest of the node sees its protocol-24 links. */
class LinksV24NodeTest {

  private final LinkTestNodes nodes = new LinkTestNodes();
  private final List<AutoCloseable> open = new ArrayList<>();
  private final int maxConnections = Settings.MAX_CONNECTIONS;

  @AfterEach
  void tearDown() throws Exception {
    Settings.MAX_CONNECTIONS = maxConnections;
    for (AutoCloseable one : open) {
      one.close();
    }
    nodes.close();
  }

  /** A light client of the node, established on both sides. */
  private RawClient lightClient(Node node) throws IOException, GeneralSecurityException {
    RawClient client = new RawClient(node.port);
    open.add(client);
    EstablishedV24 session = nodes.lightClient(client, List.of());
    // the node sends its first PING once it has established the link
    session.receive(client.next(session::accepts, session.minimumLength()));
    return client;
  }

  /**
   * Takes selector keys until none of the inbound budget is left. Cancelled keys, which the next
   * select drops, are not counted.
   */
  private void fillTheBudget() throws IOException {
    while (ConnectionHandler.selector.keys().stream().filter(SelectionKey::isValid).count()
        < Settings.MAX_INBOUND_CONNECTIONS) {
      SocketChannel idle = SocketChannel.open();
      open.add(idle);
      idle.configureBlocking(false);
      idle.register(ConnectionHandler.selector, 0);
    }
  }

  @Test
  void aFullBudgetClosesTheOldestInboundLinkLightClientsFirst() throws Exception {
    Node a = nodes.node();
    Node b = nodes.node();
    b.dial(a);
    LinkV24 nodeLink = a.awaitLink();
    RawClient first = lightClient(a);
    RawClient second = lightClient(a);
    fillTheBudget();

    RawClient third = lightClient(a);
    assertThat(first.closedByNode()).isTrue();
    fillTheBudget();
    RawClient fourth = lightClient(a);
    assertThat(second.closedByNode()).isTrue();
    assertThat(nodeLink.isEstablished()).isTrue();

    // without light clients the link of the node is the oldest one left
    third.close();
    fourth.close();
    await(() -> a.established().size() == 1);
    fillTheBudget();
    lightClient(a);
    await(() -> nodeLink.state() == LinkV24.State.CLOSED);
  }

  @Test
  void theConnectionLimitCountsAndClosesLinks() {
    Node a = nodes.node();
    Node b = nodes.node();
    Peer linked = a.dial(b);
    a.awaitDialed(linked);
    for (int port = 1; port <= 2; port++) {
      Peer dialling = new Peer("127.0.0.1", port);
      dialling.isConnecting = true;
      a.context.getPeerList().add(dialling);
    }
    Settings.MAX_CONNECTIONS = 3;

    new OutboundHandler(a.context).runOnce();

    assertThat(linked.linkV24).isNull();
    await(() -> a.links.links().isEmpty() && b.links.links().isEmpty());
  }

  @Test
  void peerJobsKeepAPeerWithALinkEvenIfItCannotBeDialled() {
    Node a = nodes.node();
    Node b = nodes.node();
    a.dial(b);
    Peer undialable = new Peer("127.0.0.1", 0);
    undialable.linkV24 = a.awaitLink();
    a.context.getPeerList().add(undialable);

    new PeerJobs(a.context).runOnce();

    assertThat(a.context.getPeerList().snapshot()).contains(undialable);
    undialable.linkV24 = null;
  }

  @Test
  void theAddressOfALinkedPeerIsNotTakenOver() {
    Node a = nodes.node();
    Node b = nodes.node();
    Peer linked = new Peer("127.0.0.1", b.port);
    linked.setNodeId(new NodeId());
    a.context.getPeerList().add(linked);
    a.redial(linked);
    a.awaitDialed(linked);
    Peer claimant = new Peer("127.0.0.1", b.port);
    claimant.setNodeId(new NodeId());

    a.context.getPeerList().add(claimant);

    assertThat(linked.getIp()).isEqualTo("127.0.0.1");
    assertThat(linked.getPort()).isEqualTo(b.port);
    assertThat(claimant.getIp()).isNull();
  }

  @Test
  void aNodeWithTheSwitchOffHasNoLinks() {
    Node off = nodes.protocol23Node();

    assertThat(off.handler.linksV24()).isNull();
    assertThat(off.handler.startedLinksV24()).isNull();
  }
}
