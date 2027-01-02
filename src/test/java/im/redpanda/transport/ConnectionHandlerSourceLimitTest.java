package im.redpanda.transport;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.ServerContext;
import im.redpanda.ops.Settings;
import im.redpanda.ops.SourceRateLimiter;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * T211: inbound connections are limited per source address right after {@code accept()}. A
 * connection over the limit is closed before any handshake state exists and without a byte sent.
 */
class ConnectionHandlerSourceLimitTest {

  @RegisterExtension final ClosedHandlers handlers = new ClosedHandlers();

  private final AtomicLong clock = new AtomicLong();
  private final List<PeerInHandshake> created = new ArrayList<>();
  private final List<SocketChannel> clients = new ArrayList<>();
  private ConnectionHandler handler;
  private int originalMaxInbound;

  @BeforeEach
  void setUp() {
    ByteBufferPool.init();
    originalMaxInbound = Settings.MAX_INBOUND_CONNECTIONS;
    // the per-source limit is what is tested here, not the global socket budget
    Settings.MAX_INBOUND_CONNECTIONS = Integer.MAX_VALUE;
    handler =
        handlers.add(
            new ConnectionHandler(
                ServerContext.buildDefaultServerContext(),
                false,
                new SourceRateLimiter(2, 1, 16, clock::get)));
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
      handler.removePeerInHandshake(peerInHandshake);
    }
  }

  @Test
  void connectionsOverTheLimitOfOneSourceAreClosedWithoutHandshakeState() throws Exception {
    try (ServerSocketChannel serverChannel = ServerSocketChannel.open()) {
      serverChannel.bind(new InetSocketAddress("127.0.0.1", 0));

      assertThat(acceptOne(serverChannel).isOpen()).isTrue();
      assertThat(acceptOne(serverChannel).isOpen()).isTrue();

      try (SocketChannel client = SocketChannel.open(serverChannel.getLocalAddress())) {
        SocketChannel accepted = serverChannel.accept();
        int handshakesBefore = handler.peerInHandshakes.size();

        handler.setupAcceptedChannel(accepted);

        assertThat(accepted.isOpen()).isFalse();
        assertThat(handler.peerInHandshakes).hasSize(handshakesBefore);
        // nothing was written: the client reads end of stream (or a reset) right away
        ByteBuffer anything = ByteBuffer.allocate(64);
        int read;
        try {
          read = client.read(anything);
        } catch (java.io.IOException reset) {
          read = -1;
        }
        assertThat(read).isEqualTo(-1);
      }
    }
  }

  @Test
  void theSourceIsAcceptedAgainOnceTokensCameBack() throws Exception {
    try (ServerSocketChannel serverChannel = ServerSocketChannel.open()) {
      serverChannel.bind(new InetSocketAddress("127.0.0.1", 0));
      acceptOne(serverChannel);
      acceptOne(serverChannel);
      assertThat(acceptOne(serverChannel).isOpen()).isFalse();

      clock.addAndGet(1_000_000_000L);

      assertThat(acceptOne(serverChannel).isOpen()).isTrue();
    }
  }

  @Test
  void theDefaultBurstIsBelowTheGlobalInboundBudget() {
    // neither one source nor one /48 alone can fill the global socket budget
    assertThat(ConnectionHandler.INBOUND_HANDSHAKE_BURST).isLessThan(originalMaxInbound);
    assertThat(ConnectionHandler.INBOUND_HANDSHAKE_AGGREGATE_BURST).isLessThan(originalMaxInbound);
    assertThat(ConnectionHandler.INBOUND_HANDSHAKE_AGGREGATE_BURST)
        .isGreaterThan(ConnectionHandler.INBOUND_HANDSHAKE_BURST);
    assertThat(ConnectionHandler.INBOUND_HANDSHAKE_AGGREGATE_REFILL_PER_SECOND)
        .isGreaterThan(ConnectionHandler.INBOUND_HANDSHAKE_REFILL_PER_SECOND);
  }

  @Test
  void theDefaultLimitNeverRefusesALabRestartStormFollowedByLabTraffic() throws Exception {
    // the e2e tests and the local lab connect every node and light client from 127.0.0.1: a restart
    // brings back all of them at once, then each node sees at most about 6 accepts a minute
    SourceRateLimiter limiter = ConnectionHandler.newInboundHandshakeLimiter(clock::get);
    InetAddress lab = InetAddress.getByName("127.0.0.1");
    for (int restart = 0; restart < 3; restart++) {
      for (int i = 0; i < 40; i++) {
        assertThat(limiter.tryAcquire(lab)).as("restart %d, connection %d", restart, i).isTrue();
      }
      for (int minute = 0; minute < 60; minute++) {
        for (int i = 0; i < 6; i++) {
          clock.addAndGet(10_000_000_000L);
          assertThat(limiter.tryAcquire(lab)).as("minute %d", minute).isTrue();
        }
      }
    }
    assertThat(limiter.rejectedTotal()).isZero();
  }

  @Test
  void theDefaultLimitNeverRefusesANeighbourInTheSameSlash48() throws Exception {
    // someone rotates through the /64s of a /48 at 8 connections a second, so that each one is a
    // fresh /64 and every connection charges the /48; a neighbour in another /64 of the same /48
    // connects every 10 seconds and must always get through. With a refill of 8/s instead of 16 the
    // /48 would run dry within the hour.
    SourceRateLimiter limiter = ConnectionHandler.newInboundHandshakeLimiter(clock::get);
    InetAddress neighbour = InetAddress.getByName("2001:db8:1:ffff::1");
    long tick = 125_000_000L; // 8 per second
    int busyGranted = 0;
    for (int i = 0; i < 8 * 3600; i++) { // one hour
      clock.addAndGet(tick);
      InetAddress busy =
          InetAddress.getByName("2001:db8:1:" + Integer.toHexString(i % 0x8000) + "::1");
      if (limiter.tryAcquire(busy)) {
        busyGranted++;
      }
      if (i % 80 == 0) {
        assertThat(limiter.acquire(neighbour))
            .as("neighbour at %d s", i / 8)
            .isEqualTo(SourceRateLimiter.Decision.GRANTED);
      }
    }
    // the rotation itself is not refused either at 8/s: the limit is not what crowds out here
    assertThat(busyGranted).isEqualTo(8 * 3600);
  }

  @Test
  void theRefusalNamesTheLevelThatRefusedAndItsLimits() throws Exception {
    InetAddress v6 = InetAddress.getByName("2001:db8:1:2::1");
    assertThat(ConnectionHandler.describeRefusal(v6, SourceRateLimiter.Decision.REFUSED_AGGREGATE))
        .isEqualTo("the /48 aggregate 2001:db8:1::/48, limit 128 at once and 16.0/s per /48");
    assertThat(ConnectionHandler.describeRefusal(v6, SourceRateLimiter.Decision.REFUSED_SOURCE))
        .isEqualTo("the source 2001:db8:1:2::/64, limit 64 at once and 2.0/s per source");
  }

  @Test
  void theDefaultLimitLetsALabFullOfLocalConnectionsThrough() throws Exception {
    // the same storm through the real accept path with the production clock; none of these
    // handshakes completes here, so beyond the cap on half-open handshakes the oldest ones are
    // closed again (ConnectionHandlerHalfOpenCapTest), which is not what this test is about
    ConnectionHandler defaults =
        handlers.add(new ConnectionHandler(ServerContext.buildDefaultServerContext(), false));
    try (ServerSocketChannel serverChannel = ServerSocketChannel.open()) {
      serverChannel.bind(new InetSocketAddress("127.0.0.1", 0));
      for (int i = 0; i < 40; i++) {
        clients.add(SocketChannel.open(serverChannel.getLocalAddress()));
        SocketChannel accepted = serverChannel.accept();
        defaults.setupAcceptedChannel(accepted);
        assertThat(accepted.isOpen()).as("connection %d", i).isTrue();
        PeerInHandshake peerInHandshake = defaults.peerInHandshakes.getLast();
        assertThat(peerInHandshake.getSocketChannel()).isSameAs(accepted);
        created.add(peerInHandshake);
      }
    }
  }

  @Test
  void aConnectionRefusedByTheGlobalBudgetCostsTheSourceNoToken() throws Exception {
    try (ServerSocketChannel serverChannel = ServerSocketChannel.open()) {
      serverChannel.bind(new InetSocketAddress("127.0.0.1", 0));
      Settings.MAX_INBOUND_CONNECTIONS = 0;
      for (int i = 0; i < 5; i++) {
        assertThat(acceptOne(serverChannel).isOpen()).isFalse();
      }

      Settings.MAX_INBOUND_CONNECTIONS = Integer.MAX_VALUE;

      // both tokens of the burst are still there
      assertThat(acceptOne(serverChannel).isOpen()).isTrue();
      assertThat(acceptOne(serverChannel).isOpen()).isTrue();
      assertThat(acceptOne(serverChannel).isOpen()).isFalse();
    }
  }

  /** Connects one client, hands the accepted channel to the handler and returns that channel. */
  private SocketChannel acceptOne(ServerSocketChannel serverChannel) throws Exception {
    clients.add(SocketChannel.open(serverChannel.getLocalAddress()));
    SocketChannel accepted = serverChannel.accept();
    int before = handler.peerInHandshakes.size();
    handler.setupAcceptedChannel(accepted);
    if (handler.peerInHandshakes.size() > before) {
      created.add(handler.peerInHandshakes.get(before));
    }
    return accepted;
  }
}
