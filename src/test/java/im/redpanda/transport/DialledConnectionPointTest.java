package im.redpanda.transport;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import im.redpanda.core.ServerContext;
import im.redpanda.identity.NodeId;
import im.redpanda.routing.graph.Node;
import im.redpanda.routing.graph.NodeCodec;
import im.redpanda.routing.graph.NodeConnectionPointsSeenJob;
import java.io.IOException;
import java.nio.channels.SelectableChannel;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.SocketChannel;
import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/** Only an address this node dialled itself counts as reached; an announced port does not. */
class DialledConnectionPointTest {

  @RegisterExtension final ClosedHandlers handlers = new ClosedHandlers();

  static {
    java.security.Security.addProvider(new org.bouncycastle.jce.provider.BouncyCastleProvider());
  }

  private final ServerContext serverContext = ServerContext.buildDefaultServerContext();
  private final ConnectionHandler connectionHandler =
      handlers.add(new ConnectionHandler(serverContext, false));
  private final NodeId identity = NodeId.generateWithSimpleKey();

  /** "ip:port" to the stored confirmed mark, for every point of the peer's node. */
  private Map<String, Boolean> points() {
    Node node = Node.getByKademliaId(serverContext, identity.getKademliaId());
    Map<String, Boolean> points = new LinkedHashMap<>();
    for (JsonElement element : NodeCodec.nodeToJson(node).getAsJsonArray("connectionPoints")) {
      JsonObject point = element.getAsJsonObject();
      points.put(
          point.get("ip").getAsString() + ":" + point.get("port").getAsInt(),
          point.get("confirmed").getAsBoolean());
    }
    return points;
  }

  private void connect(Peer peer, PeerInHandshake handshake, int announcedPort) throws IOException {
    handshake.setPeer(peer);
    handshake.setPort(announcedPort);
    handshake.setIdentity(identity.getKademliaId());
    handshake.setNodeId(identity);
    Selector selector = Selector.open();
    handshake.setKey(new NoopSelectionKey(selector));
    connectionHandler.addPeerInHandshake(handshake);
    assertThat(connectionHandler.setupConnection(peer, handshake)).isTrue();
  }

  private void seenJob() {
    new NodeConnectionPointsSeenJob(serverContext).work();
  }

  @Test
  void theAnnouncedPortOfAnIncomingConnectionIsNotConfirmed() throws IOException {
    ByteBufferPool.init();
    try (SocketChannel channel = SocketChannel.open()) {
      connect(
          new Peer("127.0.0.1", 4000, identity), new PeerInHandshake("127.0.0.1", channel), 4000);
      assertThat(points()).containsExactly(Map.entry("127.0.0.1:4000", false));

      seenJob();
      assertThat(points()).containsExactly(Map.entry("127.0.0.1:4000", false));
    }
  }

  @Test
  void onlyTheDialledAddressIsConfirmed() throws IOException {
    ByteBufferPool.init();
    Peer peer = new Peer("127.0.0.1", 5000, identity);
    try (SocketChannel channel = SocketChannel.open()) {
      connect(peer, new PeerInHandshake("127.0.0.1", peer, channel), 4000);
      assertThat(points())
          .containsOnly(Map.entry("127.0.0.1:5000", true), Map.entry("127.0.0.1:4000", false));
      Node node = Node.getByKademliaId(serverContext, identity.getKademliaId());
      assertThat(node.latestSeenConnectionPoint().getPort()).isEqualTo(5000);

      seenJob();
      assertThat(points())
          .as("a later sighting keeps the mark")
          .containsEntry("127.0.0.1:5000", true);
    }
  }

  /** The stored JSON of the point at this ip. */
  private JsonObject point(String ip) {
    Node node = Node.getByKademliaId(serverContext, identity.getKademliaId());
    for (JsonElement element : NodeCodec.nodeToJson(node).getAsJsonArray("connectionPoints")) {
      if (element.getAsJsonObject().get("ip").getAsString().equals(ip)) {
        return element.getAsJsonObject();
      }
    }
    throw new AssertionError("no connection point for " + ip);
  }

  @Test
  void anIncomingConnectionReportsItsOwnAddressNotTheOneOfThePeerObject() throws IOException {
    ByteBufferPool.init();
    Node node = new Node(serverContext, identity);
    node.seen("192.0.2.1", 5000, true);
    for (int i = 0; i < 5; i++) {
      node.incrRetry("192.0.2.1", 5000);
    }
    long longAgo = System.currentTimeMillis() - 3_600_000;
    node.latestSeenConnectionPoint().setLastSeen(longAgo);
    try (SocketChannel channel = SocketChannel.open()) {
      connect(
          new Peer("192.0.2.1", 5000, identity),
          new PeerInHandshake("198.51.100.7", channel),
          4000);

      seenJob();

      assertThat(node.latestSeenConnectionPoint().getIp()).isEqualTo("198.51.100.7");
      assertThat(point("192.0.2.1").get("retries").getAsInt()).isEqualTo(5);
      assertThat(point("192.0.2.1").get("lastSeen").getAsLong()).isEqualTo(longAgo);
    }
  }

  @Test
  void anAnnouncedAddressOfThePeerObjectIsNotTakenAsSighted() throws IOException {
    ByteBufferPool.init();
    Node node = new Node(serverContext, identity);
    node.addConnectionPoint("203.0.113.99", 5000);
    try (SocketChannel channel = SocketChannel.open()) {
      connect(
          new Peer("203.0.113.99", 5000, identity),
          new PeerInHandshake("198.51.100.7", channel),
          4000);

      seenJob();

      assertThat(node.latestSeenConnectionPoint().getIp()).isEqualTo("198.51.100.7");
    }
  }

  @Test
  void theSeenJobRefreshesTheDialledPoint() throws IOException {
    ByteBufferPool.init();
    Peer peer = new Peer("127.0.0.1", 5000, identity);
    try (SocketChannel channel = SocketChannel.open()) {
      connect(peer, new PeerInHandshake("127.0.0.1", peer, channel), 4000);
      Node node = Node.getByKademliaId(serverContext, identity.getKademliaId());
      Node.ConnectionPoint dialled = node.latestSeenConnectionPoint();
      long longAgo = System.currentTimeMillis() - 3_600_000;
      dialled.setLastSeen(longAgo);
      // the peer object may take over the announced port later
      peer.port = 4000;

      seenJob();

      assertThat(dialled.getPort()).isEqualTo(5000);
      assertThat(dialled.getLastSeen()).isGreaterThan(longAgo);
    }
  }

  @Test
  void aSuccessfulDialIsConfirmedEvenIfTheAddressWasUnknown() throws IOException {
    new Node(serverContext, identity);

    LinksV24.of(serverContext, connectionHandler)
        .dialSucceeded(new Peer("192.0.2.1", 5000, identity), "192.0.2.1", 5000);

    assertThat(points()).containsExactly(Map.entry("192.0.2.1:5000", true));
  }

  private static final class NoopSelectionKey extends SelectionKey {
    private final Selector selector;

    NoopSelectionKey(Selector selector) {
      this.selector = selector;
    }

    @Override
    public SelectableChannel channel() {
      throw new UnsupportedOperationException();
    }

    @Override
    public Selector selector() {
      return selector;
    }

    @Override
    public boolean isValid() {
      return true;
    }

    @Override
    public void cancel() {
      // no-op
    }

    @Override
    public int interestOps() {
      return 0;
    }

    @Override
    public SelectionKey interestOps(int ops) {
      return this;
    }

    @Override
    public int readyOps() {
      return 0;
    }
  }
}
