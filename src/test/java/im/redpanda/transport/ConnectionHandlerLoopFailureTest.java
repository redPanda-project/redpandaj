package im.redpanda.transport;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.Server;
import im.redpanda.core.ServerContext;
import im.redpanda.identity.NodeId;
import im.redpanda.ops.ProcessRestart;
import java.io.File;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.SelectableChannel;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.nio.channels.spi.AbstractSelectableChannel;
import java.nio.channels.spi.AbstractSelector;
import java.nio.channels.spi.SelectorProvider;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ConnectionHandlerLoopFailureTest {

  @TempDir File dir;

  private final AtomicInteger saves = new AtomicInteger();
  private final AtomicInteger exits = new AtomicInteger();
  private final List<SocketChannel> channels = new ArrayList<>();

  private final ServerContext context = ServerContext.buildDefaultServerContext();

  private Selector originalSelector;
  private ServerSocketChannel server;
  private ConnectionHandler handler;
  private Thread loop;

  @BeforeEach
  void setUp() throws IOException {
    ByteBufferPool.init();
    Server.setShuttingDown(false);
    ConnectionHandler.doneRead.clear();
    originalSelector = ConnectionHandler.selector;
    ConnectionHandler.selector = Selector.open();
    server = ServerSocketChannel.open();
    server.bind(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0));
    handler = recording(new ConnectionHandler(context, false));
  }

  private ConnectionHandler recording(ConnectionHandler created) {
    created.minimumUptimeMillis = 0;
    created.processRestart =
        new ProcessRestart(
            marker(), ignored -> saves.incrementAndGet(), exits::incrementAndGet, () -> {}, 0);
    return created;
  }

  @AfterEach
  void tearDown() throws Exception {
    stop();
    for (SocketChannel channel : channels) {
      channel.close();
    }
    server.close();
    ConnectionHandler.selector.close();
    ConnectionHandler.selector = originalSelector;
    ConnectionHandler.doneRead.clear();
    ConnectionHandler.peerInHandshakes.clear();
    ConnectionHandler.workingRead.clear();
    LinkTestNodes.removeReaderThreadsOf(Set.of(context));
    Server.setShuttingDown(false);
  }

  @Test
  void errorOfOneConnectionLeavesTheOtherServed() throws Exception {
    CountDownLatch served = new CountDownLatch(1);
    Peer broken =
        new TestPeer() {
          @Override
          public void encrypteOutputdata() {
            throw new AssertionError("broken connection");
          }
        };
    Peer healthy =
        new TestPeer() {
          @Override
          public void encrypteOutputdata() {
            served.countDown();
          }
        };
    register(broken);
    register(healthy);

    startLoop();

    assertThat(served.await(10, TimeUnit.SECONDS)).isTrue();
    await(() -> !broken.getSocketChannel().isOpen());
    assertThat(healthy.getSocketChannel().isOpen()).isTrue();
    assertThat(loop.isAlive()).isTrue();
  }

  @Test
  void errorForOnePeerReadBackLeavesTheNextHandled() throws Exception {
    CountDownLatch handled = new CountDownLatch(1);
    Peer broken =
        new TestPeer() {
          @Override
          public boolean setWriteBufferFilled() {
            throw new AssertionError("broken peer");
          }
        };
    Peer next =
        new TestPeer() {
          @Override
          public boolean setWriteBufferFilled() {
            handled.countDown();
            return true;
          }
        };
    register(broken);
    ConnectionHandler.doneRead.add(broken);
    ConnectionHandler.doneRead.add(next);

    startLoop();

    assertThat(handled.await(10, TimeUnit.SECONDS)).isTrue();
    assertThat(broken.getSocketChannel().isOpen()).isFalse();
    assertThat(loop.isAlive()).isTrue();
  }

  @Test
  void closedSelectorEndsTheLoopAndRestartsOnce() throws Exception {
    ConnectionHandler.selector.close();

    handler.start();
    handler.join(10_000);

    assertThat(handler.isAlive()).isFalse();
    assertThat(marker()).exists();
    assertThat(saves).hasValue(1);
    assertThat(exits).hasValue(1);
  }

  @Test
  void regularShutdownDoesNotRestart() throws Exception {
    CountDownLatch running = new CountDownLatch(1);
    ConnectionHandler.doneRead.add(
        new TestPeer() {
          @Override
          public boolean setWriteBufferFilled() {
            running.countDown();
            return true;
          }
        });
    handler.start();
    assertThat(running.await(10, TimeUnit.SECONDS)).isTrue();

    Server.setShuttingDown(true);
    ConnectionHandler.selector.wakeup();
    handler.join(10_000);

    assertThat(handler.isAlive()).isFalse();
    assertThat(marker()).doesNotExist();
    assertThat(saves).hasValue(0);
    assertThat(exits).hasValue(0);
  }

  @Test
  void failedAcceptIsTriedAgainAndOtherConnectionsGoOn() throws Exception {
    AtomicInteger calls = new AtomicInteger();
    CountDownLatch failed = new CountDownLatch(1);
    CountDownLatch accepted = new CountDownLatch(1);
    CountDownLatch handled = new CountDownLatch(1);
    handler =
        recording(
            new ConnectionHandler(context, false) {
              @Override
              SocketChannel accept(ServerSocketChannel listening) throws IOException {
                switch (calls.incrementAndGet()) {
                  case 1 -> {
                    failed.countDown();
                    throw new IOException("first");
                  }
                  case 2 -> throw new IllegalStateException("second");
                  case 3 -> throw new AssertionError("third");
                  default -> {
                    return listening.accept();
                  }
                }
              }

              @Override
              void setupAcceptedChannel(SocketChannel channel) {
                channels.add(channel);
                accepted.countDown();
              }
            });
    server.configureBlocking(false);
    handler.addServerSocketChannel(server);
    channels.add(SocketChannel.open(server.getLocalAddress()));

    long started = System.nanoTime();
    startLoop();

    assertThat(failed.await(10, TimeUnit.SECONDS)).isTrue();
    ConnectionHandler.doneRead.add(
        new TestPeer() {
          @Override
          public boolean setWriteBufferFilled() {
            handled.countDown();
            return true;
          }
        });
    ConnectionHandler.selector.wakeup();
    assertThat(handled.await(10, TimeUnit.SECONDS)).isTrue();
    assertThat(accepted.getCount()).isOne();
    assertThat(accepted.await(10, TimeUnit.SECONDS)).isTrue();
    assertThat(calls).hasValue(4);
    // the listening socket rested after each failure
    assertThat(System.nanoTime() - started)
        .isGreaterThanOrEqualTo(
            TimeUnit.MILLISECONDS.toNanos(3 * ConnectionHandler.ACCEPT_RETRY_MILLIS));
  }

  @Test
  void errorBetweenTheConnectionsDoesNotEndTheLoop() throws Exception {
    CountDownLatch handled = new CountDownLatch(1);
    Selector real = ConnectionHandler.selector;
    AtomicInteger rounds = new AtomicInteger();
    ConnectionHandler.selector =
        new FailingSelector(
            () -> {
              if (rounds.incrementAndGet() == 1) {
                throw new AssertionError("once");
              }
              handled.countDown();
            });
    try {
      startLoop();

      assertThat(handled.await(10, TimeUnit.SECONDS)).isTrue();
      assertThat(loop.isAlive()).isTrue();
    } finally {
      stop();
      ConnectionHandler.selector = real;
    }
  }

  @Test
  void errorWhileQueueingForReadingLeavesThePeerReadable() throws Exception {
    BlockingQueue<Peer> original = ConnectionHandler.peersToReadAndParse;
    Peer peer = new TestPeer();
    register(peer);
    peer.getSelectionKey().interestOps(SelectionKey.OP_READ);
    channels.get(1).write(ByteBuffer.wrap(new byte[] {1}));
    ConnectionHandler.peersToReadAndParse =
        new LinkedBlockingQueue<>() {
          @Override
          public boolean offer(Peer offered) {
            throw new AssertionError("cannot queue");
          }
        };
    try {
      startLoop();

      await(() -> !peer.getSocketChannel().isOpen());
      stop();
      assertThat(ConnectionHandler.workingRead).doesNotContain(peer);
    } finally {
      ConnectionHandler.peersToReadAndParse = original;
    }
  }

  @Test
  void errorOfAReplacedChannelKeepsTheNewerConnection() throws Exception {
    Peer peer =
        new TestPeer() {
          @Override
          public void encrypteOutputdata() {
            throw new AssertionError("old channel");
          }
        };
    register(peer);
    SocketChannel old = peer.getSocketChannel();
    SocketChannel newer = SocketChannel.open(server.getLocalAddress());
    channels.add(newer);
    peer.setSocketChannel(newer);

    startLoop();

    await(() -> !old.isOpen());
    stop();
    assertThat(newer.isOpen()).isTrue();
  }

  @Test
  void errorInAHandshakeClosesAndForgetsIt() throws Exception {
    SocketChannel client = connect();
    PeerInHandshake handshake =
        new PeerInHandshake("127.0.0.1", client) {
          @Override
          public boolean isEncryptionActive() {
            throw new AssertionError("broken handshake");
          }
        };
    handler.addPeerInHandshake(handshake);
    client.register(ConnectionHandler.selector, SelectionKey.OP_READ, handshake);
    channels.get(1).write(ByteBuffer.wrap(new byte[] {1}));

    startLoop();

    await(() -> !client.isOpen());
    stop();
    assertThat(ConnectionHandler.peerInHandshakes).doesNotContain(handshake);
  }

  @Test
  void errorOfALinkClosesTheLink() throws Exception {
    LinkTestNodes nodes = new LinkTestNodes();
    Selector real = ConnectionHandler.selector;
    try {
      SocketChannel client = connect();
      LinkV24 link = new LinkV24(nodes.node().links, client, InetAddress.getLoopbackAddress(), 1);
      Set<SelectionKey> ready = ConcurrentHashMap.newKeySet();
      ready.add(new FailingKey(client, link));
      ConnectionHandler.selector = new FailingSelector(() -> {}, ready);

      startLoop();

      await(() -> !client.isOpen());
      assertThat(link.state()).isEqualTo(LinkV24.State.CLOSED);
      assertThat(loop.isAlive()).isTrue();
    } finally {
      stop();
      ConnectionHandler.selector = real;
      nodes.close();
      Server.setShuttingDown(false);
    }
  }

  @Test
  void cleanUpThatFailsStillClosesTheChannel() throws Exception {
    CountDownLatch next = new CountDownLatch(1);
    Peer served =
        new TestPeer() {
          @Override
          public void encrypteOutputdata() {
            throw new AssertionError("broken connection");
          }

          @Override
          public void disconnect(String reason) {
            throw new AssertionError("broken clean-up");
          }
        };
    Peer readBack =
        new TestPeer() {
          @Override
          public boolean setWriteBufferFilled() {
            throw new AssertionError("broken peer");
          }

          @Override
          public void disconnect(String reason) {
            throw new AssertionError("broken clean-up");
          }
        };
    register(served);
    register(readBack);
    readBack.getSelectionKey().interestOps(0);
    ConnectionHandler.doneRead.add(readBack);
    ConnectionHandler.doneRead.add(
        new TestPeer() {
          @Override
          public boolean setWriteBufferFilled() {
            next.countDown();
            return true;
          }
        });

    startLoop();

    assertThat(next.await(10, TimeUnit.SECONDS)).isTrue();
    await(() -> !served.getSocketChannel().isOpen());
    assertThat(readBack.getSocketChannel().isOpen()).isFalse();
    assertThat(loop.isAlive()).isTrue();
  }

  @Test
  void loopThatDiesDuringAShutdownDoesNotRestart() throws Exception {
    dieInTheLoop(() -> Server.setShuttingDown(true));

    assertThat(marker()).doesNotExist();
    assertThat(exits).hasValue(0);
  }

  @Test
  void loopThatDiesEarlyWaitsBeforeTheRestart() throws Exception {
    handler.minimumUptimeMillis = 500;
    long started = System.nanoTime();

    dieInTheLoop(() -> {});

    assertThat(System.nanoTime() - started).isGreaterThanOrEqualTo(500_000_000L);
    assertThat(exits).hasValue(1);
  }

  @Test
  void shutdownEndsTheWaitWithoutARestart() throws Exception {
    handler.minimumUptimeMillis = 60_000;
    ConnectionHandler.selector.close();
    handler.start();
    await(() -> handler.getState() == Thread.State.TIMED_WAITING);

    Server.setShuttingDown(true);
    handler.join(10_000);

    assertThat(handler.isAlive()).isFalse();
    assertThat(exits).hasValue(0);
  }

  @Test
  void interruptEndsTheWait() throws Exception {
    handler.minimumUptimeMillis = 60_000;
    ConnectionHandler.selector.close();
    handler.start();
    await(() -> handler.getState() == Thread.State.TIMED_WAITING);

    handler.interrupt();
    handler.join(10_000);

    assertThat(handler.isAlive()).isFalse();
    assertThat(exits).hasValue(1);
  }

  /** Runs the thread with a queue whose first use throws out of the loop. */
  private void dieInTheLoop(Runnable first) throws InterruptedException {
    BlockingQueue<Peer> original = ConnectionHandler.doneRead;
    ConnectionHandler.doneRead =
        new LinkedBlockingQueue<>() {
          @Override
          public Peer poll() {
            first.run();
            throw new AssertionError("loop dies");
          }
        };
    try {
      handler.start();
      handler.join(10_000);
      assertThat(handler.isAlive()).isFalse();
    } finally {
      ConnectionHandler.doneRead = original;
    }
  }

  private SocketChannel connect() throws IOException {
    SocketChannel client = SocketChannel.open(server.getLocalAddress());
    channels.add(client);
    channels.add(server.accept());
    client.configureBlocking(false);
    return client;
  }

  private File marker() {
    return new File(dir, ".restart");
  }

  private void register(Peer peer) throws IOException {
    SocketChannel client = connect();
    peer.setSocketChannel(client);
    peer.writeBufferCrypted = ByteBuffer.allocate(16);
    peer.setSelectionKey(client.register(ConnectionHandler.selector, SelectionKey.OP_WRITE, peer));
  }

  private void startLoop() {
    loop = new Thread(handler::serveSelector);
    loop.start();
  }

  private void stop() throws InterruptedException {
    Server.setShuttingDown(true);
    if (ConnectionHandler.selector.isOpen()) {
      ConnectionHandler.selector.wakeup();
    }
    if (loop != null) {
      loop.join(10_000);
    }
    handler.join(10_000);
  }

  private static void await(java.util.function.BooleanSupplier condition)
      throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (!condition.getAsBoolean()) {
      assertThat(System.nanoTime()).isLessThan(deadline);
      Thread.sleep(5);
    }
  }

  private static class TestPeer extends Peer {
    TestPeer() {
      super("127.0.0.1", 1, NodeId.generateWithSimpleKey());
    }
  }

  /** Ready without keys; {@code onSelectedKeys} runs once a round. */
  private static final class FailingSelector extends AbstractSelector {
    private final Runnable onSelectedKeys;

    private final Set<SelectionKey> ready;

    FailingSelector(Runnable onSelectedKeys) {
      this(onSelectedKeys, Set.of());
    }

    FailingSelector(Runnable onSelectedKeys, Set<SelectionKey> ready) {
      super(SelectorProvider.provider());
      this.onSelectedKeys = onSelectedKeys;
      this.ready = ready;
    }

    @Override
    protected void implCloseSelector() {
      // nothing to release
    }

    @Override
    protected SelectionKey register(AbstractSelectableChannel channel, int ops, Object att) {
      throw new UnsupportedOperationException();
    }

    @Override
    public Set<SelectionKey> keys() {
      return Set.of();
    }

    @Override
    public Set<SelectionKey> selectedKeys() {
      onSelectedKeys.run();
      return ready;
    }

    @Override
    public int selectNow() {
      return 0;
    }

    @Override
    public int select(long timeout) {
      return 1;
    }

    @Override
    public int select() {
      return 1;
    }

    @Override
    public Selector wakeup() {
      return this;
    }
  }

  /** A valid key whose ready set cannot be read. */
  private static final class FailingKey extends SelectionKey {
    private final SocketChannel channel;

    FailingKey(SocketChannel channel, Object attachment) {
      this.channel = channel;
      attach(attachment);
    }

    @Override
    public SelectableChannel channel() {
      return channel;
    }

    @Override
    public Selector selector() {
      throw new UnsupportedOperationException();
    }

    @Override
    public boolean isValid() {
      return true;
    }

    @Override
    public void cancel() {
      // nothing registered
    }

    @Override
    public int interestOps() {
      throw new UnsupportedOperationException();
    }

    @Override
    public SelectionKey interestOps(int ops) {
      throw new UnsupportedOperationException();
    }

    @Override
    public int readyOps() {
      throw new AssertionError("broken link");
    }
  }
}
