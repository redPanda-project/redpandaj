package im.redpanda.transport;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.Server;
import im.redpanda.core.ServerContext;
import im.redpanda.crypto.SuiteId;
import im.redpanda.crypto.identity.BundleVerifier;
import im.redpanda.crypto.identity.IdentitySpeaker;
import im.redpanda.crypto.identity.TestSpeakers;
import im.redpanda.crypto.suite.Protocol24Suites;
import im.redpanda.crypto.suite.SuiteRegistry;
import im.redpanda.identity.crypt.SecureRandoms;
import im.redpanda.ops.ProcessRestart;
import im.redpanda.ops.SourceRateLimiter;
import im.redpanda.transport.v24.EstablishedV24;
import im.redpanda.transport.v24.FrameReaderV24;
import im.redpanda.transport.v24.HandshakeV24;
import im.redpanda.transport.v24.TestEnvironments;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.reflect.Field;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.StandardSocketOptions;
import java.nio.channels.SelectionKey;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.security.GeneralSecurityException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.apache.logging.log4j.core.config.Property;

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
  private volatile Long frozenAt;
  private final List<Node> nodes = new ArrayList<>();
  private Thread selectorThread;

  /** What a node is built from; the defaults are those of a ready node without a timer. */
  static final class Settings24 {
    SuiteId[] suites = {L_H1};
    SuiteRegistry registry = Protocol24Suites.registry();
    int workers = 2;
    int ownWorkers = 2;
    int clientWorkers = 2;
    int writeQueueBytes = 256 * 1024;
    long tickMillis = 0;

    /**
     * Wide open: a test that steps by PING and PONG with the clock held would use up the burst of a
     * node and only fail as a condition not reached. A test of the limit sets the standard one.
     */
    int pingBurst = 10_000;

    Runnable onKem = () -> {};
    Runnable onSign = () -> {};

    /** Runs on the thread of every reading of the node's clock. */
    Runnable onClock = () -> {};

    /** Runs before the node's handler releases the half-open slot of a connection. */
    Consumer<HalfOpenConnection> onRelease = handle -> {};

    /** Whether the handler does not release the slot after all. */
    Predicate<HalfOpenConnection> keepSlot = handle -> false;

    /** Instead of the test environment and identity: the links as the node builds them. */
    Consumer<ServerContext> production;

    /** With {@link #production}: the clock of the test and no timer. */
    boolean manualClock;

    Supplier<byte[]> nonces = () -> SecureRandoms.randomBytes(32);

    /** The per-source limit of the node's handler; wide open unless a test needs it. */
    SourceRateLimiter limiter = new SourceRateLimiter(10_000, 10_000, 16, System::nanoTime);

    boolean ready = true;
    int sendBuffer;

    /** Whether the node's policy has its suites as SUNSET. */
    boolean sunset;

    /** Instead of the node's test identity and verifier: those of a measurement. */
    IdentitySpeaker identity;

    BundleVerifier bundles;

    /** Instead of a new test identity: the one of this node. */
    TestSpeakers.Node own;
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
      if (protocol24) {
        context.setSuiteRegistry(settings.registry);
      }
      handler =
          new ConnectionHandler(context, false, settings.limiter) {
            @Override
            void releaseHalfOpen(HalfOpenConnection handle) {
              settings.onRelease.accept(handle);
              if (!settings.keepSlot.test(handle)) {
                super.releaseHalfOpen(handle);
              }
            }
          };
      recordRestarts(handler);
      context.setConnectionHandler(handler);
      if (protocol24 && settings.production != null) {
        settings.production.accept(context);
        speaker = context.getOwnIdentity().speaker().orElseThrow();
        links =
            settings.manualClock
                ? LinksV24.of(
                    context,
                    handler,
                    new LinksV24.Config(2, 4, 2, 256 * 1024, 0, 1_000, 65_000, settings.pingBurst),
                    LinkTestNodes.this::nanoTime)
                : LinksV24.of(context, handler);
        handler.setLinksV24(links);
      } else if (protocol24) {
        if (settings.identity != null) {
          speaker = settings.identity;
        } else {
          TestSpeakers.Node own = settings.own != null ? settings.own : speakers.node();
          context.setOwnIdentity(own.identity());
          speaker = speakers.observed(own, () -> settings.onSign.run());
        }
        Optional<HandshakeV24.Environment> environment =
            settings.ready
                ? Optional.of(
                    TestEnvironments.environment(
                        settings.registry,
                        settings.bundles != null ? settings.bundles : speakers.verifier(),
                        () -> settings.nonces.get(),
                        () -> settings.onKem.run(),
                        settings.suites))
                : Optional.empty();
        Optional<HandshakeV24.Environment> built =
            settings.sunset
                ? Optional.of(
                    TestEnvironments.sunsetEnvironment(
                        speakers.verifier(), () -> settings.nonces.get(), settings.suites))
                : environment;
        links =
            new LinksV24(
                context,
                handler,
                () -> built,
                () -> Optional.of(speaker),
                new LinksV24.Config(
                    settings.workers,
                    settings.ownWorkers,
                    settings.clientWorkers,
                    settings.writeQueueBytes,
                    settings.tickMillis,
                    1_000,
                    65_000,
                    settings.pingBurst),
                () -> {
                  settings.onClock.run();
                  return LinkTestNodes.this.nanoTime();
                });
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

  private final AtomicInteger restarts = new AtomicInteger();

  /** The restarts asked for so far, for a test which ends a selector thread itself. */
  int takeRestarts() {
    return restarts.getAndSet(0);
  }

  /** A loop that dies in a test must neither end the JVM nor write a marker. */
  void recordRestarts(ConnectionHandler handler) {
    handler.minimumUptimeMillis = 0;
    handler.processRestart =
        new ProcessRestart(
            new File("."), context -> {}, restarts::incrementAndGet, () -> {}, 60_000);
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

  private long nanoTime() {
    Long frozen = frozenAt;
    return (frozen != null ? frozen : System.nanoTime()) + offset.get();
  }

  /**
   * Stops the clock of all links: from now on only {@link #advance} moves it, so that rates and
   * deadlines do not depend on how fast the machine is. {@link #await} keeps to real time.
   */
  void freezeClock() {
    frozenAt = System.nanoTime();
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
      removeOwnReaderThreads();
      assertThat(restarts).as("restarts asked for by a selector thread").hasValue(0);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /**
   * Takes the reader threads of these nodes out of the list shared by the JVM, to which every
   * started handler adds one. Its length is limited, and a reader over the limit stops before it
   * reads, also in a later test.
   */
  private void removeOwnReaderThreads() {
    removeReaderThreadsOf(nodes.stream().map(node -> node.context).collect(Collectors.toSet()));
  }

  static void removeReaderThreadsOf(Set<ServerContext> own) {
    ConnectionReaderThread.threadLock.lock();
    try {
      Field list = ConnectionReaderThread.class.getDeclaredField("threads");
      list.setAccessible(true);
      Field context = ConnectionReaderThread.class.getDeclaredField("serverContext");
      context.setAccessible(true);
      for (Iterator<?> readers = ((List<?>) list.get(null)).iterator(); readers.hasNext(); ) {
        if (own.contains((ServerContext) context.get(readers.next()))) {
          readers.remove();
        }
      }
    } catch (ReflectiveOperationException e) {
      throw new IllegalStateException(e);
    } finally {
      ConnectionReaderThread.threadLock.unlock();
    }
  }

  /** Whether no task of the link runs or waits for a worker. */
  static boolean idle(LinkV24 link) {
    Object tasks = field(link, "tasks");
    synchronized (tasks) {
      return !(boolean) field(link, "running");
    }
  }

  /** The commands the link holds back. To be looked at only while {@link #idle}. */
  static Collection<?> heldCommands(LinkV24 link) {
    return (Collection<?>) field(link, "commands");
  }

  private static Object field(LinkV24 link, String name) {
    try {
      Field field = LinkV24.class.getDeclaredField(name);
      field.setAccessible(true);
      return field.get(link);
    } catch (ReflectiveOperationException e) {
      throw new IllegalStateException(e);
    }
  }

  /** The selector key of a link. */
  static SelectionKey keyOf(LinkV24 link) {
    return ConnectionHandler.selector.keys().stream()
        .filter(key -> key.attachment() == link)
        .findFirst()
        .orElseThrow();
  }

  /** Whether the current thread is inside this method of {@link LinkV24}. */
  static boolean inLinkMethod(String method) {
    return StackWalker.getInstance()
        .walk(
            frames ->
                frames.anyMatch(
                    frame ->
                        frame.getClassName().equals(LinkV24.class.getName())
                            && frame.getMethodName().equals(method)));
  }

  EstablishedV24 lightClient(RawClient client, List<Byte> traffic)
      throws IOException, GeneralSecurityException {
    return lightClient(client, traffic, false);
  }

  /**
   * A light client handshake by hand. Its last frame and the given traffic go out in one write.
   *
   * @param inPieces whether the hello goes out byte by byte
   */
  EstablishedV24 lightClient(RawClient client, List<Byte> traffic, boolean inPieces)
      throws IOException, GeneralSecurityException {
    return lightClient(client, traffic, inPieces, 1);
  }

  /** As above, with the policy epoch the client's hello names. */
  EstablishedV24 lightClient(RawClient client, List<Byte> traffic, boolean inPieces, long epoch)
      throws IOException, GeneralSecurityException {
    HandshakeV24 handshake =
        HandshakeV24.lightClient(
            TestEnvironments.environmentAt(epoch, speakers.verifier(), () -> new byte[32], L_H1));
    for (byte[] frame : handshake.start()) {
      if (inPieces) {
        for (byte one : frame) {
          client.send(new byte[] {one});
        }
      } else {
        client.send(frame);
      }
    }
    ByteArrayOutputStream last = new ByteArrayOutputStream();
    while (handshake.established().isEmpty()) {
      List<byte[]> send =
          handshake.receive(client.next(handshake::accepts, handshake::minimumLength));
      if (handshake.established().isPresent()) {
        send.forEach(last::writeBytes);
      } else {
        for (byte[] frame : send) {
          client.send(frame);
        }
      }
    }
    EstablishedV24 session = handshake.established().orElseThrow();
    for (byte type : traffic) {
      last.writeBytes(session.seal(type, new byte[0]));
    }
    client.send(last.toByteArray());
    return session;
  }

  /** A blocking client of one node that speaks the protocol by hand. */
  static final class RawClient implements AutoCloseable {
    final Socket socket;
    final FrameReaderV24 reader = new FrameReaderV24();

    RawClient(int port) throws IOException {
      this(port, 0);
    }

    RawClient(int port, int receiveBuffer) throws IOException {
      this(port, receiveBuffer, null);
    }

    /** From the given loopback address, or from any if it is null. */
    RawClient(int port, int receiveBuffer, String from) throws IOException {
      socket = new Socket();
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

    /** The other direction: a connection that a node has dialled. */
    RawClient(Socket accepted) throws IOException {
      socket = accepted;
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
      return next(accepts, type -> minimumLength);
    }

    FrameReaderV24.Frame next(
        FrameReaderV24.Accepts accepts, FrameReaderV24.MinimumLength minimumLength)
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

  /** What some classes log at a level or above while it is open. */
  static final class Logged extends AbstractAppender implements AutoCloseable {
    final List<String> messages = new CopyOnWriteArrayList<>();
    final List<Throwable> thrown = new CopyOnWriteArrayList<>();
    private final LoggerContext context = (LoggerContext) LogManager.getContext(false);
    private final List<String> loggers = new ArrayList<>();

    Logged(Level level, Class<?>... classes) {
      super("LinkTestAppender", null, null, true, Property.EMPTY_ARRAY);
      start();
      for (Class<?> type : classes) {
        LoggerConfig config = new LoggerConfig(type.getName(), level, false);
        config.addAppender(this, level, null);
        context.getConfiguration().addLogger(type.getName(), config);
        loggers.add(type.getName());
      }
      context.updateLoggers();
    }

    @Override
    public void append(LogEvent event) {
      messages.add(event.getMessage().getFormattedMessage());
      if (event.getThrown() != null) {
        thrown.add(event.getThrown());
      }
    }

    @Override
    public void close() {
      loggers.forEach(context.getConfiguration()::removeLogger);
      context.updateLoggers();
      stop();
    }
  }
}
