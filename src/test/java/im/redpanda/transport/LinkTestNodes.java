package im.redpanda.transport;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.Server;
import im.redpanda.core.ServerContext;
import im.redpanda.crypto.SuiteId;
import im.redpanda.crypto.identity.BundleVerifier;
import im.redpanda.crypto.identity.IdentitySpeaker;
import im.redpanda.crypto.identity.TestSpeakers;
import im.redpanda.identity.crypt.SecureRandoms;
import im.redpanda.ops.SourceRateLimiter;
import im.redpanda.transport.v24.FrameReaderV24;
import im.redpanda.transport.v24.HandshakeV24;
import im.redpanda.transport.v24.TestEnvironments;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.StandardSocketOptions;
import java.nio.channels.SelectionKey;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.security.GeneralSecurityException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

/**
 * Protocol-24 nodes in one JVM for the tests of the links: real sockets on the loopback, one
 * selector thread for all of them (the selector is shared by every handler of a JVM) and a clock
 * the test can move.
 */
final class LinkTestNodes implements AutoCloseable {

  static final SuiteId L_H1 = SuiteId.of(0x0111);
  static final SuiteId L_H2 = SuiteId.of(0x0112);

  final TestSpeakers speakers = new TestSpeakers();
  private final AtomicLong offset = new AtomicLong();
  private final List<Node> nodes = new ArrayList<>();
  private Thread selectorThread;

  /** What a node is built from; the defaults are those of a ready node without a timer. */
  static final class Settings24 {
    SuiteId[] suites = {L_H1};
    int workers = 2;
    int workerQueue = 256;
    int writeQueueBytes = 256 * 1024;
    long tickMillis = 0;
    Runnable onKem = () -> {};
    Runnable onSign = () -> {};
    Supplier<byte[]> nonces = () -> SecureRandoms.randomBytes(32);
    boolean ready = true;
    int sendBuffer;

    /** Instead of the node's test identity and verifier: those of a measurement. */
    IdentitySpeaker identity;

    BundleVerifier bundles;
  }

  /** One node: its handler, its links and a listening socket that hands over to the handler. */
  final class Node {
    final ServerContext context = ServerContext.buildDefaultServerContext();
    final ConnectionHandler handler;
    final LinksV24 links;
    final IdentitySpeaker speaker;
    final int port;
    final AtomicInteger accepted = new AtomicInteger();
    private final ServerSocketChannel server;
    private final Thread acceptor;

    private Node(boolean protocol24, Settings24 settings) throws IOException {
      server = ServerSocketChannel.open();
      server.bind(new InetSocketAddress("127.0.0.1", 0));
      port = ((InetSocketAddress) server.getLocalAddress()).getPort();
      context.setPort(port);
      context.setProtocol24(protocol24);
      handler =
          new ConnectionHandler(
              context, false, new SourceRateLimiter(10_000, 10_000, 16, System::nanoTime));
      context.setConnectionHandler(handler);
      if (protocol24) {
        speaker =
            settings.identity != null
                ? settings.identity
                : speakers.observed(speakers.node(), () -> settings.onSign.run());
        Optional<HandshakeV24.Environment> environment =
            settings.ready
                ? Optional.of(
                    TestEnvironments.environment(
                        settings.bundles != null ? settings.bundles : speakers.verifier(),
                        () -> settings.nonces.get(),
                        () -> settings.onKem.run(),
                        settings.suites))
                : Optional.empty();
        links =
            new LinksV24(
                context,
                handler,
                () -> environment,
                () -> Optional.of(speaker),
                new LinksV24.Config(
                    settings.workers,
                    settings.workerQueue,
                    settings.writeQueueBytes,
                    settings.tickMillis,
                    1_000,
                    65_000),
                () -> System.nanoTime() + offset.get());
        handler.setLinksV24(links);
      } else {
        speaker = null;
        links = null;
      }
      acceptor =
          new Thread(
              () -> {
                while (server.isOpen()) {
                  try {
                    SocketChannel channel = server.accept();
                    if (settings.sendBuffer > 0) {
                      channel.setOption(StandardSocketOptions.SO_SNDBUF, settings.sendBuffer);
                    }
                    accepted.incrementAndGet();
                    // as if accepted on the selector thread: it must not see the key before its
                    // attachment
                    ConnectionHandler.selectorLock.lock();
                    try {
                      handler.setupAcceptedChannel(channel);
                    } finally {
                      ConnectionHandler.selectorLock.unlock();
                    }
                  } catch (IOException e) {
                    return;
                  }
                }
              });
      acceptor.setDaemon(true);
      acceptor.start();
    }

    /** Dials {@code other} as the outbound thread does, with a peer in the own list. */
    Peer dial(Node other) {
      Peer peer = new Peer("127.0.0.1", other.port);
      context.getPeerList().add(peer);
      redial(peer);
      return peer;
    }

    void redial(Peer peer) {
      assertThat(OutboundHandler.connectTo(context, peer)).isTrue();
    }

    /** The link of a dialled peer, once its handshake is handed over. */
    LinkV24 awaitDialed(Peer peer) {
      await(() -> !peer.isConnecting && peer.linkV24 != null);
      return peer.linkV24;
    }

    /** The only established link, waited for. */
    LinkV24 awaitLink() {
      await(() -> established().size() == 1);
      return established().get(0);
    }

    List<LinkV24> established() {
      return links.links().stream().filter(LinkV24::isEstablished).toList();
    }

    int halfOpen() {
      return handler.getHalfOpenHandshakeCap().openHandles();
    }
  }

  LinkTestNodes() {
    ByteBufferPool.init();
    Server.setShuttingDown(false);
    forgetWhatEarlierTestsLeft();
  }

  /** The selector and its queues are shared by the JVM; a selector thread must start clean. */
  private static void forgetWhatEarlierTestsLeft() {
    ConnectionHandler.doneRead.clear();
    ConnectionHandler.peersToReadAndParse.clear();
    ConnectionHandler.workingRead.clear();
    try {
      for (SelectionKey key : ConnectionHandler.selector.keys()) {
        key.cancel();
        key.channel().close();
      }
      ConnectionHandler.selector.selectNow();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  Node node() {
    return node(new Settings24());
  }

  Node node(Settings24 settings) {
    return create(true, settings);
  }

  /** A node with the protocol 24 switch off. */
  Node protocol23Node() {
    return create(false, new Settings24());
  }

  private Node create(boolean protocol24, Settings24 settings) {
    try {
      Node node = new Node(protocol24, settings);
      nodes.add(node);
      if (selectorThread == null) {
        selectorThread = node.handler;
        node.handler.start();
      }
      return node;
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  Thread selectorThread() {
    return selectorThread;
  }

  /** Moves the clock of all links forward. */
  void advance(Duration time) {
    offset.addAndGet(time.toNanos());
  }

  static void await(BooleanSupplier condition) {
    long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
    while (!condition.getAsBoolean()) {
      if (System.nanoTime() >= deadline) {
        StringBuilder dump = new StringBuilder("condition not reached in time");
        Thread.getAllStackTraces()
            .forEach(
                (thread, stack) -> {
                  if (thread.getName().startsWith("link24")
                      || thread.getName().equals("IncomingHandler")) {
                    dump.append('\n')
                        .append(thread.getName())
                        .append(' ')
                        .append(thread.getState());
                    for (StackTraceElement element : stack) {
                      dump.append("\n  ").append(element);
                    }
                  }
                });
        throw new AssertionError(dump.toString());
      }
      Thread.onSpinWait();
      try {
        Thread.sleep(2);
      } catch (InterruptedException e) {
        throw new IllegalStateException(e);
      }
    }
  }

  /** Stops the selector thread, as a node shutdown does, and waits for it. */
  void stopSelectorThread() {
    if (selectorThread == null) {
      return;
    }
    Server.setShuttingDown(true);
    ConnectionHandler.selector.wakeup();
    try {
      selectorThread.join(10_000);
    } catch (InterruptedException e) {
      throw new IllegalStateException(e);
    }
    assertThat(selectorThread.isAlive()).isFalse();
    Server.setShuttingDown(false);
  }

  @Override
  public void close() {
    try {
      for (Node node : nodes) {
        node.server.close();
        if (node.links != null) {
          node.links.stop();
        }
      }
      ConnectionHandler.peerInHandshakes.forEach(
          handshake -> {
            try {
              handshake.getSocketChannel().close();
            } catch (IOException e) {
              throw new UncheckedIOException(e);
            }
          });
      ConnectionHandler.peerInHandshakes.clear();
      stopSelectorThread();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** A blocking client of one node that speaks the protocol by hand. */
  static final class RawClient implements AutoCloseable {
    final Socket socket = new Socket();
    final FrameReaderV24 reader = new FrameReaderV24();

    RawClient(int port) throws IOException {
      this(port, 0);
    }

    RawClient(int port, int receiveBuffer) throws IOException {
      this(port, receiveBuffer, null);
    }

    /** From the given loopback address, or from any if it is null. */
    RawClient(int port, int receiveBuffer, String from) throws IOException {
      if (from != null) {
        socket.bind(new InetSocketAddress(from, 0));
      }
      if (receiveBuffer > 0) {
        socket.setReceiveBufferSize(receiveBuffer);
      }
      socket.connect(new InetSocketAddress("127.0.0.1", port));
      socket.setSoTimeout(20_000);
      socket.setTcpNoDelay(true);
    }

    void send(byte[] bytes) throws IOException {
      socket.getOutputStream().write(bytes);
      socket.getOutputStream().flush();
    }

    /** Whether the node closes the connection, after whatever it still sends. */
    boolean closedByNode() {
      try {
        byte[] buffer = new byte[4096];
        while (socket.getInputStream().read(buffer) >= 0) {
          // what the node had already sent
        }
        return true;
      } catch (java.net.SocketTimeoutException e) {
        return false;
      } catch (IOException e) {
        return true;
      }
    }

    FrameReaderV24.Frame next(FrameReaderV24.Accepts accepts, int minimumLength)
        throws IOException, GeneralSecurityException {
      byte[] buffer = new byte[4096];
      while (true) {
        Optional<FrameReaderV24.Frame> frame = reader.next(accepts, minimumLength);
        if (frame.isPresent()) {
          return frame.get();
        }
        int read = socket.getInputStream().read(buffer);
        if (read < 0) {
          throw new IOException("closed by the node");
        }
        byte[] bytes = new byte[read];
        System.arraycopy(buffer, 0, bytes, 0, read);
        reader.feed(bytes);
      }
    }

    @Override
    public void close() throws IOException {
      socket.close();
    }
  }
}
