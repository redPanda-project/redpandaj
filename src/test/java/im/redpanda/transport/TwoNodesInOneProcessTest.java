package im.redpanda.transport;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.Server;
import im.redpanda.core.ServerContext;
import im.redpanda.identity.NodeId;
import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Nodes which share a process do not share the state of their connections. */
class TwoNodesInOneProcessTest {

  private final List<Node> nodes = new ArrayList<>();
  private final List<SocketChannel> clients = new ArrayList<>();

  /** One node with a listening socket on a port of its own. */
  private static final class Node {
    final ServerContext context = ServerContext.buildDefaultServerContext();
    final ConnectionHandler handler = new ConnectionHandler(context, false);
    final ServerSocketChannel server;
    final int port;

    Node() throws IOException {
      context.setConnectionHandler(handler);
      server = ServerSocketChannel.open();
      server.configureBlocking(false);
      server.bind(new InetSocketAddress("127.0.0.1", 0));
      port = ((InetSocketAddress) server.getLocalAddress()).getPort();
      context.setPort(port);
    }

    List<PeerInHandshake> handshakes() {
      handler.getPeerInHandshakesLock().lock();
      try {
        return new ArrayList<>(handler.peerInHandshakes);
      } finally {
        handler.getPeerInHandshakesLock().unlock();
      }
    }
  }

  @BeforeEach
  void setUp() {
    ByteBufferPool.init();
    Server.setShuttingDown(false);
  }

  @AfterEach
  void tearDown() throws Exception {
    Server.setShuttingDown(true);
    for (Node node : nodes) {
      node.handler.selector.wakeup();
      node.handler.join(10_000);
    }
    for (SocketChannel client : clients) {
      client.close();
    }
    for (Node node : nodes) {
      for (PeerInHandshake handshake : node.handshakes()) {
        handshake.getSocketChannel().close();
      }
      node.context.getPeerList().snapshot().forEach(peer -> peer.disconnect("end of the test"));
      node.server.close();
      node.handler.close();
    }
    Server.setShuttingDown(false);
  }

  private Node node() throws IOException {
    Node node = new Node();
    nodes.add(node);
    return node;
  }

  private Node startedNode() throws IOException {
    Node node = node();
    node.handler.addServerSocketChannel(node.server);
    node.handler.start();
    return node;
  }

  @Test
  void halfOpenHandshakesStayWithTheirNode() throws Exception {
    Node first = startedNode();
    Node second = startedNode();
    AtomicReference<Throwable> failure = new AtomicReference<>();
    Thread reaper =
        new Thread(
            () -> {
              try {
                PeerJobs jobs = new PeerJobs(second.context);
                while (!Thread.currentThread().isInterrupted()) {
                  jobs.reapStaleHandshakes();
                }
              } catch (Throwable e) {
                failure.set(e);
              }
            });
    reaper.start();
    try {
      connect(first, 10);
      connect(second, 7);
      await(() -> first.handshakes().size() >= 10 && second.handshakes().size() >= 7);

      assertThat(first.handshakes()).hasSize(10);
      assertThat(second.handshakes()).hasSize(7).doesNotContainAnyElementsOf(first.handshakes());

      // stale for the reaper of the other node, which must not see them
      for (PeerInHandshake handshake : first.handshakes()) {
        ageOut(handshake);
      }
      new PeerJobs(second.context).reapStaleHandshakes();

      assertThat(first.handshakes())
          .hasSize(10)
          .allMatch(handshake -> handshake.getSocketChannel().isOpen());
    } finally {
      reaper.interrupt();
      reaper.join(10_000);
    }
    assertThat(failure.get()).isNull();
  }

  @Test
  void aPeerReadByOneNodeStaysInItsQueues() throws Exception {
    Node first = node();
    Node second = node();
    connect(first, 1);
    SocketChannel accepted = first.server.accept();
    clients.add(accepted);
    accepted.configureBlocking(false);
    SelectionKey key = accepted.register(first.handler.selector, SelectionKey.OP_READ);
    Peer peer = new Peer("127.0.0.1", 1, NodeId.generateWithSimpleKey());
    peer.setSocketChannel(accepted);
    peer.setSelectionKey(key, first.handler.selectorLock);
    key.attach(peer);

    Method readable =
        ConnectionHandler.class.getDeclaredMethod("handleKeyReadable", SelectionKey.class);
    readable.setAccessible(true);
    readable.invoke(first.handler, key);

    assertThat(first.handler.peersToReadAndParse).containsExactly(peer);
    assertThat(first.handler.workingRead).containsExactly(peer);
    assertThat(second.handler.peersToReadAndParse).isEmpty();
    assertThat(second.handler.workingRead).isEmpty();
  }

  @Test
  void aConnectionIsCountedAndReadByItsTwoEndsOnly() throws Exception {
    Node dialling = startedNode();
    Node accepting = startedNode();
    Node idle = startedNode();
    Peer peer = new Peer("127.0.0.1", accepting.port);
    dialling.context.getPeerList().add(peer);

    assertThat(OutboundHandler.connectTo(dialling.context, peer)).isTrue();
    await(() -> dialling.context.getInBytes() > 0 && accepting.context.getInBytes() > 0);
    await(() -> peer.isConnected());

    assertThat(accepting.context.isNatOpen()).isTrue();
    assertThat(dialling.context.isNatOpen()).isFalse();
    assertThat(idle.context.isNatOpen()).isFalse();
    assertThat(idle.context.getInBytes()).isZero();
    assertThat(idle.context.getOutBytes()).isZero();
    assertThat(idle.context.getPeerList().size()).isZero();
    for (Node node : nodes) {
      node.handler.readerThreadLock.lock();
      try {
        assertThat(node.handler.readerThreads).hasSize(1);
      } finally {
        node.handler.readerThreadLock.unlock();
      }
    }
  }

  @Test
  void aHandlerThatHasEndedKeepsNeitherSelectorNorReader() throws Exception {
    Node node = startedNode();
    await(() -> readers(node) == 1);

    Server.setShuttingDown(true);
    node.handler.selector.wakeup();
    node.handler.join(10_000);

    assertThat(node.handler.selector.isOpen()).isFalse();
    await(() -> readers(node) == 0);
  }

  @Test
  void aWriteAfterTheEndLeavesThePeerAlone() throws Exception {
    Node node = node();
    connect(node, 1);
    SocketChannel accepted = node.server.accept();
    clients.add(accepted);
    accepted.configureBlocking(false);
    Peer peer = new Peer("127.0.0.1", 1, NodeId.generateWithSimpleKey());
    peer.setSocketChannel(accepted);
    peer.setSelectionKey(
        accepted.register(node.handler.selector, SelectionKey.OP_READ), node.handler.selectorLock);
    peer.setConnected(true);
    peer.writeBuffer = ByteBuffer.allocate(16);

    node.handler.close();

    assertThat(peer.setWriteBufferFilled()).isFalse();
    peer.sendPing();
    assertThat(peer.isConnected()).isTrue();
    assertThat(accepted.isOpen()).isTrue();
  }

  private static int readers(Node node) {
    node.handler.readerThreadLock.lock();
    try {
      return node.handler.readerThreads.size();
    } finally {
      node.handler.readerThreadLock.unlock();
    }
  }

  @Test
  void eachNodeDialsWithItsOwnOutboundHandler() throws Exception {
    Node first = node();
    Node second = node();
    new Server(first.context, first.handler);
    OutboundHandler firsts = first.context.getOutboundHandler();
    new Server(second.context, second.handler);

    assertThat(first.context.getOutboundHandler()).isSameAs(firsts);
    assertThat(second.context.getOutboundHandler()).isNotSameAs(firsts);
  }

  @Test
  void theFailuresOfOneNodeDoNotSilenceThoseOfAnother() throws Exception {
    Node first = node();
    Node second = node();
    List<String> reported = new ArrayList<>();
    Logger logger = (Logger) LogManager.getLogger(RepeatedFailureReport.class);
    AbstractAppender appender =
        new AbstractAppender("reported", null, null, true, Property.EMPTY_ARRAY) {
          @Override
          public void append(LogEvent event) {
            String message = event.getMessage().getFormattedMessage();
            if (message.contains("failed, going on")) {
              reported.add(message);
            }
          }
        };
    appender.start();
    logger.addAppender(appender);
    try {
      // the lookup of a peer with an id dereferences the store
      first.context.setNodeStore(null);
      second.context.setNodeStore(null);
      for (int i = 0; i < 4; i++) {
        takeBack(first);
      }
      assertThat(reported).hasSize(3);

      takeBack(second);

      assertThat(reported).hasSize(4);
    } finally {
      logger.removeAppender(appender);
      appender.stop();
    }
  }

  private static void takeBack(Node node) {
    OutboundHandler.takeBackDialAttempt(
        node.context, new Peer("127.0.0.1", 1, NodeId.generateWithSimpleKey()));
  }

  private void connect(Node node, int count) throws IOException {
    for (int i = 0; i < count; i++) {
      clients.add(SocketChannel.open(new InetSocketAddress("127.0.0.1", node.port)));
    }
  }

  private static void ageOut(PeerInHandshake handshake) throws ReflectiveOperationException {
    Field createdAt = PeerInHandshake.class.getDeclaredField("createdAt");
    createdAt.setAccessible(true);
    createdAt.setLong(
        handshake, System.currentTimeMillis() - PeerJobs.HANDSHAKE_TIMEOUT_MS - 1000L);
  }

  private static void await(BooleanSupplier condition) {
    long deadline = System.nanoTime() + 20_000_000_000L;
    while (!condition.getAsBoolean()) {
      assertThat(System.nanoTime()).as("condition reached in time").isLessThan(deadline);
      Thread.onSpinWait();
    }
  }
}
