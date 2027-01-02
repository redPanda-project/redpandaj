package im.redpanda.transport;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.Command;
import im.redpanda.core.ServerContext;
import im.redpanda.identity.NodeId;
import im.redpanda.ops.Settings;
import im.redpanda.ops.SourceConcurrencyCap;
import im.redpanda.ops.SourceRateLimiter;
import java.lang.reflect.Field;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.StandardSocketOptions;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * T211: the number of half-open inbound handshakes is capped per IPv4 address and per IPv6 /48. A
 * new handshake over the cap evicts the oldest one of the same key; with the global inbound budget
 * full, a new handshake the per-source limit grants evicts the oldest one of all sources; every end
 * of a half-open handshake gives its slot back, and the handshake ends that used to leave the
 * socket open until the reaper now close it.
 */
class ConnectionHandlerHalfOpenCapTest {

  @RegisterExtension final ClosedHandlers handlers = new ClosedHandlers();

  static {
    java.security.Security.addProvider(new org.bouncycastle.jce.provider.BouncyCastleProvider());
  }

  private static final long SECOND = 1_000_000_000L;

  private final AtomicLong clock = new AtomicLong();
  private final List<PeerInHandshake> created = new ArrayList<>();
  private final List<SocketChannel> clients = new ArrayList<>();
  private int originalMaxInbound;
  private ServerContext serverContext;

  @BeforeEach
  void setUp() {
    ByteBufferPool.init();
    originalMaxInbound = Settings.MAX_INBOUND_CONNECTIONS;
    Settings.MAX_INBOUND_CONNECTIONS = Integer.MAX_VALUE;
    serverContext = ServerContext.buildDefaultServerContext();
  }

  @AfterEach
  void tearDown() throws Exception {
    Settings.MAX_INBOUND_CONNECTIONS = originalMaxInbound;
    for (SocketChannel client : clients) {
      client.close();
    }
    for (PeerInHandshake peerInHandshake : created) {
      SelectionKey key = peerInHandshake.getKey();
      if (key != null) {
        key.cancel();
      }
      peerInHandshake.getSocketChannel().close();
    }
  }

  private ConnectionHandler handler(int perIpv4, int perIpv6Slash48) {
    return handlers.add(
        new ConnectionHandler(
            serverContext,
            false,
            new SourceRateLimiter(1000, 1000, 16, clock::get),
            new SourceConcurrencyCap<>(perIpv4, perIpv6Slash48)));
  }

  /** Connects one client, hands the accepted channel to the handler and returns that channel. */
  private PeerInHandshake acceptOne(ConnectionHandler handler, ServerSocketChannel serverChannel)
      throws Exception {
    return acceptFrom(handler, serverChannel, "127.0.0.1");
  }

  /** Connects one client from {@code clientIp} (a loopback address) and accepts it. */
  private SocketChannel connectAndAccept(ServerSocketChannel serverChannel, String clientIp)
      throws Exception {
    SocketChannel client = SocketChannel.open();
    clients.add(client);
    client.bind(new InetSocketAddress(clientIp, 0));
    client.connect(serverChannel.getLocalAddress());
    return serverChannel.accept();
  }

  /** Like {@link #acceptOne}, with the client connecting from {@code clientIp}. */
  private PeerInHandshake acceptFrom(
      ConnectionHandler handler, ServerSocketChannel serverChannel, String clientIp)
      throws Exception {
    SocketChannel accepted = connectAndAccept(serverChannel, clientIp);
    handler.setupAcceptedChannel(accepted);
    for (PeerInHandshake peerInHandshake : handler.peerInHandshakes) {
      if (peerInHandshake.getSocketChannel() == accepted) {
        created.add(peerInHandshake);
        return peerInHandshake;
      }
    }
    throw new AssertionError("no handshake for the accepted connection");
  }

  // ---------------------------------------------------------------------------------------------
  // eviction on the accept path

  @Test
  void anAcceptOverTheCapEvictsTheOldestHandshakeOfThatSourceAndProceeds() throws Exception {
    ConnectionHandler handler = handler(2, 2);
    InetAddress local = InetAddress.getByName("127.0.0.1");
    try (ServerSocketChannel serverChannel = ServerSocketChannel.open()) {
      serverChannel.bind(new InetSocketAddress("127.0.0.1", 0));
      PeerInHandshake oldest = acceptOne(handler, serverChannel);
      PeerInHandshake second = acceptOne(handler, serverChannel);
      SelectionKey oldestKey = oldest.getKey();

      PeerInHandshake third = acceptOne(handler, serverChannel);

      // the oldest is gone: socket closed, key cancelled, out of the list, slot given back
      assertThat(oldest.getSocketChannel().isOpen()).isFalse();
      assertThat(oldestKey.isValid()).isFalse();
      assertThat(handler.peerInHandshakes).doesNotContain(oldest);
      // the new one proceeds like any other accept
      assertThat(third.getSocketChannel().isOpen()).isTrue();
      assertThat(third.getKey().isValid()).isTrue();
      assertThat(third.getKey().attachment()).isSameAs(third);
      assertThat(handler.peerInHandshakes).contains(second, third);
      assertThat(handler.getHalfOpenHandshakeCap().openHandles(local)).isEqualTo(2);
      assertThat(handler.getHalfOpenHandshakeCap().evictedTotal()).isEqualTo(1);

      // ending the evicted handshake again changes nothing
      handler.removePeerInHandshake(oldest);
      assertThat(handler.getHalfOpenHandshakeCap().openHandles(local)).isEqualTo(2);
    }
  }

  @Test
  void anAcceptRefusedByThePerSourceLimitTakesNoSlot() throws Exception {
    ConnectionHandler handler =
        handlers.add(
            new ConnectionHandler(
                serverContext,
                false,
                new SourceRateLimiter(1, 1, 16, clock::get),
                new SourceConcurrencyCap<>(2, 2)));
    try (ServerSocketChannel serverChannel = ServerSocketChannel.open()) {
      serverChannel.bind(new InetSocketAddress("127.0.0.1", 0));
      PeerInHandshake first = acceptOne(handler, serverChannel);
      clients.add(SocketChannel.open(serverChannel.getLocalAddress()));
      handler.setupAcceptedChannel(serverChannel.accept());

      assertThat(handler.getHalfOpenHandshakeCap().openHandles()).isEqualTo(1);
      assertThat(first.getSocketChannel().isOpen()).isTrue();
    }
  }

  @Test
  void theEvictionSummaryNamesTheKeyAndItsCap() throws Exception {
    ConnectionHandler handler = handlers.add(new ConnectionHandler(serverContext, false));
    assertThat(handler.describeHalfOpenCap(InetAddress.getByName("192.0.2.1")))
        .isEqualTo("the source 192.0.2.1, cap 32 half-open handshakes per IPv4 address");
    assertThat(handler.describeHalfOpenCap(InetAddress.getByName("::ffff:192.0.2.1")))
        .isEqualTo("the source 192.0.2.1, cap 32 half-open handshakes per IPv4 address");
    assertThat(handler.describeHalfOpenCap(InetAddress.getByName("2001:db8:1:2::1")))
        .isEqualTo("the /48 2001:db8:1::/48, cap 48 half-open handshakes per /48");
  }

  @Test
  void evictionsAreSummarisedInOneLineWithCountKeyAndCapAndNoStackTrace() throws Exception {
    String loggerName = ConnectionHandler.class.getName();
    List<LogEvent> events = new CopyOnWriteArrayList<>();
    LoggerContext context = (LoggerContext) LogManager.getContext(false);
    AbstractAppender appender =
        new AbstractAppender("HalfOpenCapEvictionLog", null, null, true, Property.EMPTY_ARRAY) {
          @Override
          public void append(LogEvent event) {
            events.add(event.toImmutable());
          }
        };
    appender.start();
    LoggerConfig loggerConfig = new LoggerConfig(loggerName, Level.ALL, false);
    loggerConfig.addAppender(appender, Level.ALL, null);
    context.getConfiguration().addLogger(loggerName, loggerConfig);
    context.updateLoggers();
    try (ServerSocketChannel serverChannel = ServerSocketChannel.open()) {
      serverChannel.bind(new InetSocketAddress("127.0.0.1", 0));
      ConnectionHandler handler = handler(1, 1);
      for (int i = 0; i < 4; i++) {
        acceptOne(handler, serverChannel);
      }
      assertThat(handler.getHalfOpenHandshakeCap().evictedTotal()).isEqualTo(3);
    } finally {
      context.getConfiguration().removeLogger(loggerName);
      context.updateLoggers();
      appender.stop();
    }
    List<LogEvent> summaries =
        events.stream()
            .filter(e -> e.getMessage().getFormattedMessage().contains("half-open handshake cap"))
            .toList();
    // the first eviction is reported right away, the next two wait for the interval to pass
    assertThat(summaries).hasSize(1);
    assertThat(summaries.getFirst().getLevel()).isEqualTo(Level.WARN);
    assertThat(summaries.getFirst().getThrown()).isNull();
    assertThat(summaries.getFirst().getMessage().getFormattedMessage())
        .contains("closed 1 ")
        .contains("the source 127.0.0.1")
        .contains("cap 1 half-open handshakes per IPv4 address");
  }

  @Test
  void aConnectionToOurselvesGivesTheSlotBack() throws Exception {
    runHandshakeEnd(
        (peerInHandshake, identity, client) -> {
          // the 30-byte handshake announces our own identity
          peerInHandshake.setStatus(0);
          peerInHandshake.setIdentity(null);
          ByteBuffer handshake = ByteBuffer.allocate(30);
          handshake.put("3m3w".getBytes(java.nio.charset.StandardCharsets.US_ASCII));
          handshake.put((byte) im.redpanda.core.Server.VERSION);
          handshake.put((byte) 0);
          handshake.put(serverContext.getOwnNodeId().getBytes());
          handshake.putInt(0);
          handshake.flip();
          client.write(handshake);
        });
  }

  // ---------------------------------------------------------------------------------------------
  // release on every end of a half-open handshake

  @Test
  void aCompletedHandshakeGivesItsSlotBack() throws Exception {
    ConnectionHandler handler = handler(2, 2);
    NodeId identity = NodeId.generateWithSimpleKey();
    try (ServerSocketChannel serverChannel = ServerSocketChannel.open();
        Selector selector = Selector.open()) {
      serverChannel.bind(new InetSocketAddress("127.0.0.1", 0));
      try (SocketChannel client = SocketChannel.open(serverChannel.getLocalAddress())) {
        SocketChannel accepted = serverChannel.accept();
        accepted.configureBlocking(false);
        Peer peer = new Peer("127.0.0.1", 0, identity);
        PeerInHandshake peerInHandshake = new PeerInHandshake("127.0.0.1", accepted);
        peerInHandshake.setPeer(peer);
        peerInHandshake.setLightClient(true); // skips the Node lookups in setupConnection
        peerInHandshake.setIdentity(identity.getKademliaId());
        peerInHandshake.setNodeId(identity);
        SelectionKey key = accepted.register(selector, SelectionKey.OP_READ, peerInHandshake);
        peerInHandshake.setKey(key);
        handler
            .getHalfOpenHandshakeCap()
            .acquire(InetAddress.getLoopbackAddress(), peerInHandshake);
        handler.addPeerInHandshake(peerInHandshake);

        try {
          assertThat(handler.setupConnection(peer, peerInHandshake)).isTrue();

          assertThat(handler.getHalfOpenHandshakeCap().openHandles()).isZero();
          assertThat(handler.peerInHandshakes).doesNotContain(peerInHandshake);
          assertThat(accepted.isOpen()).as("the connection now belongs to the peer").isTrue();
        } finally {
          peer.disconnect("test done");
          accepted.close();
        }
      }
    }
  }

  @Test
  void aPublicKeyOfAnotherIdentityGivesTheSlotBack() throws Exception {
    runHandshakeEnd(
        (peerInHandshake, identity, client) ->
            write(client, Command.SEND_PUBLIC_KEY, NodeId.generateWithSimpleKey().exportPublic()));
  }

  @Test
  void aMalformedPublicKeyGivesTheSlotBack() throws Exception {
    runHandshakeEnd(
        (peerInHandshake, identity, client) ->
            write(client, Command.SEND_PUBLIC_KEY, new byte[NodeId.PUBLIC_KEYLEN]));
  }

  @Test
  void aDegenerateEphemeralKeyGivesTheSlotBack() throws Exception {
    runHandshakeEnd(
        (peerInHandshake, identity, client) -> {
          peerInHandshake.setNodeId(NodeId.importPublic(identity.exportPublic()));
          peerInHandshake.setStatus(-1);
          write(client, Command.ACTIVATE_ENCRYPTION, new byte[32]); // small-order X25519 point
        });
  }

  @Test
  void anUnsupportedProtocolVersionGivesTheSlotBack() throws Exception {
    runHandshakeEnd(
        (peerInHandshake, identity, client) -> {
          peerInHandshake.setStatus(0);
          ByteBuffer handshake = ByteBuffer.allocate(30);
          handshake.put("3m3w".getBytes(java.nio.charset.StandardCharsets.US_ASCII));
          handshake.put((byte) 99); // no such protocol version
          handshake.put((byte) 0);
          handshake.position(30).flip();
          client.write(handshake);
        });
  }

  @Test
  void endOfStreamClosesTheSocketAndGivesTheSlotBack() throws Exception {
    runHandshakeEnd((peerInHandshake, identity, client) -> client.shutdownOutput());
  }

  @Test
  void aResetConnectionClosesTheSocketAndGivesTheSlotBack() throws Exception {
    runHandshakeEnd(
        (peerInHandshake, identity, client) -> {
          // the handshake bytes we sent on accept are unread, so the close resets the connection
          client.setOption(StandardSocketOptions.SO_LINGER, 0);
          client.close();
        });
  }

  @Test
  void anUnexpectedExceptionClosesTheSocketAndGivesTheSlotBack() throws Exception {
    runHandshakeEnd(
        (peerInHandshake, identity, client) -> {
          // the matching key arrives for a handshake without a peer object: a NullPointerException
          // inside the handshake code, i.e. the generic catch
          peerInHandshake.setPeer(null);
          write(client, Command.SEND_PUBLIC_KEY, identity.exportPublic());
        });
  }

  /** Control: a handshake that goes on keeps its slot and its socket. */
  @Test
  void theMatchingPublicKeyKeepsTheSlot() throws Exception {
    ConnectionHandler handler = handler(4, 4);
    boolean[] closed = new boolean[1];
    runHandshakeEvent(
        handler,
        (peerInHandshake, identity, client) ->
            write(client, Command.SEND_PUBLIC_KEY, identity.exportPublic()),
        (peerInHandshake, accepted) -> {
          closed[0] = !accepted.isOpen();
          assertThat(handler.peerInHandshakes).contains(peerInHandshake);
          assertThat(handler.getHalfOpenHandshakeCap().openHandles()).isEqualTo(1);
        });
    assertThat(closed[0]).isFalse();
  }

  @Test
  void anOutboundConnectThatFailsClosesTheSocket() throws Exception {
    ConnectionHandler handler = handler(4, 4);
    int closedPort;
    try (ServerSocketChannel probe = ServerSocketChannel.open()) {
      probe.bind(new InetSocketAddress("127.0.0.1", 0));
      closedPort = ((InetSocketAddress) probe.getLocalAddress()).getPort();
    }
    try (Selector selector = Selector.open();
        SocketChannel channel = SocketChannel.open()) {
      channel.configureBlocking(false);
      channel.connect(new InetSocketAddress("127.0.0.1", closedPort));
      PeerInHandshake peerInHandshake =
          new PeerInHandshake("127.0.0.1", new Peer("127.0.0.1", closedPort), channel);
      SelectionKey key = channel.register(selector, SelectionKey.OP_CONNECT, peerInHandshake);
      peerInHandshake.setKey(key);
      handler.addPeerInHandshake(peerInHandshake);
      try {
        assertThat(selector.select(10_000)).isPositive();
        selector.selectedKeys().clear();

        HandshakeTestSupport.handleHandshakeEvent(handler, key);

        assertThat(channel.isOpen()).isFalse();
        assertThat(handler.peerInHandshakes).doesNotContain(peerInHandshake);
      } finally {
        key.cancel();
        handler.removePeerInHandshake(peerInHandshake);
      }
    }
  }

  @Test
  void theReaperGivesTheSlotBack() throws Exception {
    ConnectionHandler handler = handler(4, 4);
    serverContext.setConnectionHandler(handler);
    try (SocketChannel channel = SocketChannel.open()) {
      PeerInHandshake stale = new PeerInHandshake("127.0.0.1", channel);
      PeerInHandshake fresh = new PeerInHandshake("127.0.0.1", SocketChannel.open());
      created.add(fresh);
      backdate(stale, PeerJobs.HANDSHAKE_TIMEOUT_MS + 1000L);
      handler.getHalfOpenHandshakeCap().acquire(InetAddress.getLoopbackAddress(), stale);
      handler.getHalfOpenHandshakeCap().acquire(InetAddress.getLoopbackAddress(), fresh);
      handler.addPeerInHandshake(stale);
      handler.addPeerInHandshake(fresh);

      new PeerJobs(serverContext).reapStaleHandshakes();

      assertThat(channel.isOpen()).isFalse();
      assertThat(handler.peerInHandshakes).doesNotContain(stale).contains(fresh);
      assertThat(handler.getHalfOpenHandshakeCap().openHandles()).isEqualTo(1);
      assertThat(handler.getHalfOpenHandshakeCap().release(stale)).isFalse();
    }
  }

  // ---------------------------------------------------------------------------------------------
  // the global inbound budget

  /** The budget is exactly used up by whatever is registered with the selector now. */
  private static void fillTheBudget(ConnectionHandler handler) {
    Settings.MAX_INBOUND_CONNECTIONS = handler.selector.keys().size();
  }

  @Test
  void aFullBudgetWithHalfOpenHandshakesOfSeveralSourcesEvictsTheOldestOverallAndProceeds()
      throws Exception {
    ConnectionHandler handler = handler(4, 4);
    try (ServerSocketChannel serverChannel = ServerSocketChannel.open()) {
      serverChannel.bind(new InetSocketAddress("127.0.0.1", 0));
      PeerInHandshake oldest = acceptFrom(handler, serverChannel, "127.0.0.2");
      PeerInHandshake second = acceptFrom(handler, serverChannel, "127.0.0.3");
      PeerInHandshake third = acceptFrom(handler, serverChannel, "127.0.0.2");
      SelectionKey oldestKey = oldest.getKey();
      fillTheBudget(handler);

      PeerInHandshake newcomer = acceptFrom(handler, serverChannel, "127.0.0.4");

      // the oldest half-open handshake of all sources is gone, quietly
      assertThat(oldest.getSocketChannel().isOpen()).isFalse();
      assertThat(oldestKey.isValid()).isFalse();
      assertThat(handler.peerInHandshakes).doesNotContain(oldest);
      // the new connection proceeds, the others stay
      assertThat(newcomer.getSocketChannel().isOpen()).isTrue();
      assertThat(newcomer.getKey().attachment()).isSameAs(newcomer);
      assertThat(second.getSocketChannel().isOpen()).isTrue();
      assertThat(third.getSocketChannel().isOpen()).isTrue();
      SourceConcurrencyCap<HalfOpenConnection> cap = handler.getHalfOpenHandshakeCap();
      assertThat(cap.openHandles()).isEqualTo(3);
      assertThat(cap.evictedTotal()).isEqualTo(1);
      assertThat(cap.evictedOldestOverallTotal()).isEqualTo(1);

      // ending the evicted handshake again releases nothing twice
      handler.removePeerInHandshake(oldest);
      assertThat(cap.openHandles()).isEqualTo(3);

      // the next one, still over the budget, takes the place of the next oldest
      PeerInHandshake next = acceptFrom(handler, serverChannel, "127.0.0.5");
      assertThat(second.getSocketChannel().isOpen()).isFalse();
      assertThat(next.getSocketChannel().isOpen()).isTrue();
      assertThat(cap.openHandles()).isEqualTo(3);
    }
  }

  @Test
  void aFullBudgetEvictsOnlyTheSourcesOwnOldestWhenThatSourceIsAtItsCap() throws Exception {
    ConnectionHandler handler = handler(2, 2);
    try (ServerSocketChannel serverChannel = ServerSocketChannel.open()) {
      serverChannel.bind(new InetSocketAddress("127.0.0.1", 0));
      PeerInHandshake other = acceptFrom(handler, serverChannel, "127.0.0.2");
      PeerInHandshake own1 = acceptFrom(handler, serverChannel, "127.0.0.3");
      PeerInHandshake own2 = acceptFrom(handler, serverChannel, "127.0.0.3");
      fillTheBudget(handler);

      PeerInHandshake own3 = acceptFrom(handler, serverChannel, "127.0.0.3");

      // one handshake gives way, not two
      assertThat(own1.getSocketChannel().isOpen()).isFalse();
      assertThat(other.getSocketChannel().isOpen()).isTrue();
      assertThat(own2.getSocketChannel().isOpen()).isTrue();
      assertThat(own3.getSocketChannel().isOpen()).isTrue();
      assertThat(handler.getHalfOpenHandshakeCap().evictedTotal()).isEqualTo(1);
      assertThat(handler.getHalfOpenHandshakeCap().evictedOldestOverallTotal()).isZero();
    }
  }

  @Test
  void aFullBudgetWithoutHalfOpenHandshakesRefusesWithoutChargingTheSource() throws Exception {
    // a burst of one: a charged token would refuse the second attempt below
    ConnectionHandler handler =
        handlers.add(
            new ConnectionHandler(
                serverContext,
                false,
                new SourceRateLimiter(1, 1, 16, clock::get),
                new SourceConcurrencyCap<>(4, 4)));
    try (ServerSocketChannel serverChannel = ServerSocketChannel.open()) {
      serverChannel.bind(new InetSocketAddress("127.0.0.1", 0));
      SocketChannel refused = connectAndAccept(serverChannel, "127.0.0.2");
      fillTheBudget(handler); // full of other sockets, none of them a half-open inbound handshake
      int handshakesBefore = handler.peerInHandshakes.size();

      handler.setupAcceptedChannel(refused);

      assertThat(refused.isOpen()).isFalse();
      assertThat(handler.peerInHandshakes).hasSize(handshakesBefore);
      assertThat(handler.getHalfOpenHandshakeCap().openHandles()).isZero();

      // with room again, the same source still has its token
      Settings.MAX_INBOUND_CONNECTIONS = Integer.MAX_VALUE;
      PeerInHandshake admitted = acceptFrom(handler, serverChannel, "127.0.0.2");
      assertThat(admitted.getSocketChannel().isOpen()).isTrue();
    }
  }

  @Test
  void aConnectionThePerSourceLimitRefusesEvictsNothingFromAFullBudget() throws Exception {
    ConnectionHandler handler =
        handlers.add(
            new ConnectionHandler(
                serverContext,
                false,
                new SourceRateLimiter(1, 1, 16, clock::get),
                new SourceConcurrencyCap<>(4, 4)));
    try (ServerSocketChannel serverChannel = ServerSocketChannel.open()) {
      serverChannel.bind(new InetSocketAddress("127.0.0.1", 0));
      PeerInHandshake first = acceptFrom(handler, serverChannel, "127.0.0.2");
      PeerInHandshake second = acceptFrom(handler, serverChannel, "127.0.0.3");
      fillTheBudget(handler);

      // 127.0.0.2 has used its only token
      SocketChannel refused = connectAndAccept(serverChannel, "127.0.0.2");
      handler.setupAcceptedChannel(refused);

      assertThat(refused.isOpen()).isFalse();
      assertThat(first.getSocketChannel().isOpen()).isTrue();
      assertThat(second.getSocketChannel().isOpen()).isTrue();
      assertThat(handler.getHalfOpenHandshakeCap().openHandles()).isEqualTo(2);
      assertThat(handler.getHalfOpenHandshakeCap().evictedTotal()).isZero();
    }
  }

  @Test
  void aReleasedHandshakeIsNoLongerTheOldestOverall() throws Exception {
    ConnectionHandler handler = handler(4, 4);
    try (ServerSocketChannel serverChannel = ServerSocketChannel.open()) {
      serverChannel.bind(new InetSocketAddress("127.0.0.1", 0));
      PeerInHandshake completed = acceptFrom(handler, serverChannel, "127.0.0.2");
      PeerInHandshake waiting = acceptFrom(handler, serverChannel, "127.0.0.3");
      handler.removePeerInHandshake(completed); // what setupConnection does first
      fillTheBudget(handler);

      acceptFrom(handler, serverChannel, "127.0.0.4");

      assertThat(waiting.getSocketChannel().isOpen()).isFalse();
      assertThat(completed.getSocketChannel().isOpen()).as("not touched once released").isTrue();
      assertThat(handler.getHalfOpenHandshakeCap().openHandles()).isEqualTo(1);
    }
  }

  @Test
  void theBudgetEvictionNamesTheBudget() {
    Settings.MAX_INBOUND_CONNECTIONS = 200;
    assertThat(ConnectionHandler.describeInboundBudget())
        .isEqualTo(
            "the inbound socket budget of 200 sockets, full: the oldest half-open handshake of all"
                + " sources");
  }

  // ---------------------------------------------------------------------------------------------
  // a socket a peer has taken over

  @Test
  void aHandshakeWhosePeerHasTakenTheSocketOverIsNotClosed() throws Exception {
    // setupConnection failing after Peer.setupConnectionForPeer, before the key is re-attached:
    // the key still carries the handshake, the socket belongs to the peer
    ConnectionHandler handler = handler(2, 2);
    NodeId identity = NodeId.generateWithSimpleKey();
    try (ServerSocketChannel serverChannel = ServerSocketChannel.open();
        Selector selector = Selector.open()) {
      serverChannel.bind(new InetSocketAddress("127.0.0.1", 0));
      try (SocketChannel client = SocketChannel.open(serverChannel.getLocalAddress())) {
        SocketChannel accepted = serverChannel.accept();
        accepted.configureBlocking(false);
        Peer peer =
            new Peer("127.0.0.1", 0, identity) {
              @Override
              public void setupConnectionForPeer(PeerInHandshake peerInHandshake) {
                super.setupConnectionForPeer(peerInHandshake);
                throw new IllegalStateException("fails after taking the socket over");
              }
            };
        PeerInHandshake peerInHandshake = new PeerInHandshake("127.0.0.1", accepted);
        peerInHandshake.setPeer(peer);
        peerInHandshake.setLightClient(true);
        peerInHandshake.setIdentity(identity.getKademliaId());
        peerInHandshake.setNodeId(identity);
        SelectionKey key = accepted.register(selector, SelectionKey.OP_READ, peerInHandshake);
        peerInHandshake.setKey(key);
        handler.addPeerInHandshake(peerInHandshake);
        try {
          try {
            handler.setupConnection(peer, peerInHandshake);
            throw new AssertionError("setupConnection should have failed");
          } catch (IllegalStateException expected) {
            // what the generic catch of the handshake handler then does
            ConnectionHandler.closeHandshake(key);
          }

          assertThat(key.attachment()).isSameAs(peerInHandshake);
          assertThat(key.isValid()).isFalse();
          assertThat(accepted.isOpen()).as("the socket belongs to the peer").isTrue();
        } finally {
          peer.disconnect("test done");
          accepted.close();
        }
      }
    }
  }

  @Test
  void aHandshakeWhosePeerHasNotTakenTheSocketOverIsClosed() throws Exception {
    try (ServerSocketChannel serverChannel = ServerSocketChannel.open();
        Selector selector = Selector.open()) {
      serverChannel.bind(new InetSocketAddress("127.0.0.1", 0));
      try (SocketChannel client = SocketChannel.open(serverChannel.getLocalAddress())) {
        SocketChannel accepted = serverChannel.accept();
        accepted.configureBlocking(false);
        PeerInHandshake peerInHandshake = new PeerInHandshake("127.0.0.1", accepted);
        peerInHandshake.setPeer(new Peer("127.0.0.1", 0));
        SelectionKey key = accepted.register(selector, SelectionKey.OP_READ, peerInHandshake);

        ConnectionHandler.closeHandshake(key);

        assertThat(key.isValid()).isFalse();
        assertThat(accepted.isOpen()).isFalse();
      }
    }
  }

  // ---------------------------------------------------------------------------------------------
  // the default numbers

  @Test
  void theDefaultCapsLeaveTheGlobalBudgetToOtherSourcesAndOwnPeers() {
    int budget = originalMaxInbound;
    assertThat(budget).isEqualTo(200);
    assertThat(ConnectionHandler.INBOUND_HALF_OPEN_PER_IPV4).isEqualTo(32);
    assertThat(ConnectionHandler.INBOUND_HALF_OPEN_PER_IPV6_48).isEqualTo(48);
    // the budget counts every selector key and refuses at >=: the server socket and up to
    // MAX_CONNECTIONS of the node's own peer connections come off it first
    int ownSockets = 1 + Settings.MAX_CONNECTIONS;
    assertThat(Settings.MAX_CONNECTIONS).isEqualTo(50);
    // one source alone, even a /48, cannot use up the rest, nor can four IPv4 addresses
    assertThat(ownSockets + ConnectionHandler.INBOUND_HALF_OPEN_PER_IPV6_48).isLessThan(budget);
    assertThat(ownSockets + 4 * ConnectionHandler.INBOUND_HALF_OPEN_PER_IPV4).isLessThan(budget);
    // five addresses or four /48s can: that case is what the eviction of the oldest half-open
    // handshake overall covers (see the tests of the global inbound budget above)
    assertThat(ownSockets + 5 * ConnectionHandler.INBOUND_HALF_OPEN_PER_IPV4)
        .isGreaterThanOrEqualTo(budget);
    assertThat(ownSockets + 4 * ConnectionHandler.INBOUND_HALF_OPEN_PER_IPV6_48)
        .isGreaterThanOrEqualTo(budget);
    // the cap only matters when the per-source burst could open more than it
    assertThat(ConnectionHandler.INBOUND_HALF_OPEN_PER_IPV4)
        .isLessThan(ConnectionHandler.INBOUND_HANDSHAKE_BURST);
    assertThat(ConnectionHandler.INBOUND_HALF_OPEN_PER_IPV6_48)
        .isLessThan(ConnectionHandler.INBOUND_HANDSHAKE_AGGREGATE_BURST);
  }

  @Test
  void aLabRestartStormThatCompletesQuicklyNeverEvicts() throws Exception {
    // 40 connections from 127.0.0.1 at once, accepted one per selector round through the real
    // accept path with the default numbers. A lab handshake takes milliseconds, i.e. a handful of
    // selector rounds: here every handshake completes 8 accepts after its own (more than the 6
    // other lab members a node has at all), which is the most that can be open at once
    // with the real inbound budget: nothing gives way to the budget either
    Settings.MAX_INBOUND_CONNECTIONS = originalMaxInbound;
    ConnectionHandler defaults = defaultsWithTestClock();
    InetAddress local = InetAddress.getByName("127.0.0.1");
    int completesAfter = 8;
    for (int restart = 0; restart < 3; restart++) {
      ArrayDeque<PeerInHandshake> inProgress = new ArrayDeque<>();
      try (ServerSocketChannel serverChannel = ServerSocketChannel.open()) {
        serverChannel.bind(new InetSocketAddress("127.0.0.1", 0));
        for (int i = 0; i < 40; i++) {
          PeerInHandshake peerInHandshake = acceptOne(defaults, serverChannel);
          assertThat(peerInHandshake.getSocketChannel().isOpen()).isTrue();
          inProgress.add(peerInHandshake);
          if (inProgress.size() > completesAfter) {
            defaults.removePeerInHandshake(inProgress.poll()); // what setupConnection does first
          }
        }
        while (!inProgress.isEmpty()) {
          defaults.removePeerInHandshake(inProgress.poll());
        }
      }
      clock.addAndGet(60 * SECOND);
    }
    assertThat(defaults.getHalfOpenHandshakeCap().evictedTotal()).isZero();
    assertThat(defaults.getHalfOpenHandshakeCap().evictedOldestOverallTotal()).isZero();
    assertThat(defaults.getHalfOpenHandshakeCap().openHandles(local)).isZero();
  }

  @Test
  void aStormOfMoreThanTheCapAllHalfOpenAtOnceEvictsOnlyTheExcess() throws Exception {
    // the bound of the guarantee above: if 40 handshakes from one address were all half-open at
    // the same moment, the 8 oldest would be closed (their apps reconnect after their backoff)
    // and the other 32 go on
    ConnectionHandler defaults = defaultsWithTestClock();
    try (ServerSocketChannel serverChannel = ServerSocketChannel.open()) {
      serverChannel.bind(new InetSocketAddress("127.0.0.1", 0));
      List<PeerInHandshake> all = new ArrayList<>();
      for (int i = 0; i < 40; i++) {
        all.add(acceptOne(defaults, serverChannel));
      }
      assertThat(defaults.getHalfOpenHandshakeCap().evictedTotal()).isEqualTo(8);
      for (int i = 0; i < 40; i++) {
        assertThat(all.get(i).getSocketChannel().isOpen()).as("handshake %d", i).isEqualTo(i >= 8);
      }
    }
  }

  @Test
  void aSlash48RotatingItsSlash64sAtTheAggregateRateHoldsAtMost48HalfOpen() throws Exception {
    // someone rotates through the /64s of one /48 at the full aggregate rate of 16 a second and
    // never answers; the reaper closes a handshake 10 to 15 seconds after it was opened. Without
    // the cap that is 160 to 240 half-open handshakes; with it, at most 48
    SourceRateLimiter limiter = ConnectionHandler.newInboundHandshakeLimiter(clock::get);
    SourceConcurrencyCap<Object> cap = ConnectionHandler.newHalfOpenHandshakeCap();
    ArrayDeque<long[]> opened = new ArrayDeque<>(); // [opened at, id]
    List<Object> handles = new ArrayList<>();
    long tick = SECOND / 16;
    int granted = 0;
    int maxOpen = 0;
    for (int i = 0; i < 16 * 600; i++) { // ten minutes
      long now = clock.addAndGet(tick);
      // the reaper: every handshake older than 10 s is closed at the latest 5 s later
      while (!opened.isEmpty() && now - opened.peek()[0] > 15 * SECOND) {
        cap.release(handles.get((int) opened.poll()[1]));
      }
      InetAddress address =
          InetAddress.getByName("2001:db8:1:" + Integer.toHexString(i % 0x10000) + "::1");
      Object handle = new Object();
      handles.add(handle);
      if (limiter.tryAcquire(address)) {
        granted++;
        cap.acquire(address, handle);
        opened.add(new long[] {now, handles.size() - 1});
      }
      maxOpen = Math.max(maxOpen, cap.openHandles());
    }
    assertThat(granted).isGreaterThan(16 * 590); // the rate limit is not what bounds it here
    assertThat(maxOpen).isEqualTo(ConnectionHandler.INBOUND_HALF_OPEN_PER_IPV6_48);
    assertThat(cap.openHandles(InetAddress.getByName("2001:db8:1::"))).isLessThanOrEqualTo(48);
    // a neighbouring /48 and an IPv4 source are untouched
    assertThat(cap.acquire(InetAddress.getByName("2001:db8:2::1"), new Object())).isEmpty();
    assertThat(cap.acquire(InetAddress.getByName("192.0.2.1"), new Object())).isEmpty();
  }

  // ---------------------------------------------------------------------------------------------
  // helpers

  /** The default numbers, with the test clock for the per-source rate limit. */
  private ConnectionHandler defaultsWithTestClock() {
    return handlers.add(
        new ConnectionHandler(
            serverContext,
            false,
            ConnectionHandler.newInboundHandshakeLimiter(clock::get),
            ConnectionHandler.newHalfOpenHandshakeCap()));
  }

  private interface Scenario {
    void run(PeerInHandshake peerInHandshake, NodeId peerIdentity, SocketChannel client)
        throws Exception;
  }

  private interface Check {
    void check(PeerInHandshake peerInHandshake, SocketChannel accepted) throws Exception;
  }

  /** One handshake event that ends the handshake: socket closed, out of the list, slot back. */
  private void runHandshakeEnd(Scenario scenario) throws Exception {
    ConnectionHandler handler = handler(4, 4);
    runHandshakeEvent(
        handler,
        scenario,
        (peerInHandshake, accepted) -> {
          assertThat(accepted.isOpen()).isFalse();
          assertThat(peerInHandshake.getKey().isValid()).isFalse();
          assertThat(handler.peerInHandshakes).doesNotContain(peerInHandshake);
          assertThat(handler.getHalfOpenHandshakeCap().openHandles()).isZero();
          assertThat(handler.getHalfOpenHandshakeCap().trackedKeys()).isZero();
        });
  }

  /**
   * An accepted connection whose 30-byte handshake was parsed (identity known, status 1) and that
   * holds its slot, with one selector event for what the scenario does on the client side.
   */
  private void runHandshakeEvent(ConnectionHandler handler, Scenario scenario, Check check)
      throws Exception {
    try (ServerSocketChannel serverChannel = ServerSocketChannel.open();
        Selector selector = Selector.open()) {
      serverChannel.bind(new InetSocketAddress("127.0.0.1", 0));
      SocketChannel client = SocketChannel.open(serverChannel.getLocalAddress());
      clients.add(client);
      SocketChannel accepted = serverChannel.accept();
      accepted.configureBlocking(false);
      // like the handshake sent on accept: bytes the client never reads
      accepted.write(ByteBuffer.wrap(new byte[30]));

      NodeId peerIdentity = NodeId.generateWithSimpleKey();
      PeerInHandshake peerInHandshake = new PeerInHandshake("127.0.0.1", accepted);
      peerInHandshake.setPeer(new Peer("127.0.0.1", 0));
      peerInHandshake.setProtocolVersion(23);
      peerInHandshake.setLightClient(true);
      peerInHandshake.setIdentity(peerIdentity.getKademliaId());
      peerInHandshake.setStatus(1);

      SelectionKey key = accepted.register(selector, SelectionKey.OP_READ);
      key.attach(peerInHandshake);
      peerInHandshake.setKey(key);
      handler.getHalfOpenHandshakeCap().acquire(InetAddress.getLoopbackAddress(), peerInHandshake);
      handler.addPeerInHandshake(peerInHandshake);

      try {
        scenario.run(peerInHandshake, peerIdentity, client);

        assertThat(selector.select(10_000)).isPositive();
        selector.selectedKeys().clear();
        HandshakeTestSupport.handleHandshakeEvent(handler, key);

        check.check(peerInHandshake, accepted);
      } finally {
        key.cancel();
        handler.removePeerInHandshake(peerInHandshake);
        accepted.close();
      }
    }
  }

  private static void write(SocketChannel client, byte command, byte[] payload) throws Exception {
    ByteBuffer buffer = ByteBuffer.allocate(1 + payload.length);
    buffer.put(command).put(payload).flip();
    while (buffer.hasRemaining()) {
      client.write(buffer);
    }
  }

  private static void backdate(PeerInHandshake peerInHandshake, long ageMillis) throws Exception {
    Field createdAt = PeerInHandshake.class.getDeclaredField("createdAt");
    createdAt.setAccessible(true);
    createdAt.setLong(peerInHandshake, System.currentTimeMillis() - ageMillis);
  }
}
