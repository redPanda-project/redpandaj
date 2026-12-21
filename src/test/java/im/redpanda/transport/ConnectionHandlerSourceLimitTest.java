package im.redpanda.transport;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.ServerContext;
import im.redpanda.ops.Settings;
import im.redpanda.ops.SourceRateLimiter;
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

/**
 * T211: inbound connections are limited per source address right after {@code accept()}. A
 * connection over the limit is closed before any handshake state exists and without a byte sent.
 */
class ConnectionHandlerSourceLimitTest {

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
        new ConnectionHandler(
            ServerContext.buildDefaultServerContext(),
            false,
            new SourceRateLimiter(2, 1, 16, clock::get));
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
        int handshakesBefore = ConnectionHandler.peerInHandshakes.size();

        handler.setupAcceptedChannel(accepted);

        assertThat(accepted.isOpen()).isFalse();
        assertThat(ConnectionHandler.peerInHandshakes).hasSize(handshakesBefore);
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
  void theDefaultLimitLetsALabFullOfLocalConnectionsThrough() throws Exception {
    // the e2e tests and the local lab connect every node and light client from 127.0.0.1
    ConnectionHandler defaults =
        new ConnectionHandler(ServerContext.buildDefaultServerContext(), false);
    try (ServerSocketChannel serverChannel = ServerSocketChannel.open()) {
      serverChannel.bind(new InetSocketAddress("127.0.0.1", 0));
      for (int i = 0; i < 64; i++) {
        clients.add(SocketChannel.open(serverChannel.getLocalAddress()));
        SocketChannel accepted = serverChannel.accept();
        int before = ConnectionHandler.peerInHandshakes.size();
        defaults.setupAcceptedChannel(accepted);
        assertThat(accepted.isOpen()).as("connection %d", i).isTrue();
        created.add(ConnectionHandler.peerInHandshakes.get(before));
      }
    }
    // a reconnect storm from one address meets the global socket budget before this limit
    assertThat(ConnectionHandler.INBOUND_HANDSHAKE_BURST).isGreaterThan(originalMaxInbound);
  }

  /** Connects one client, hands the accepted channel to the handler and returns that channel. */
  private SocketChannel acceptOne(ServerSocketChannel serverChannel) throws Exception {
    clients.add(SocketChannel.open(serverChannel.getLocalAddress()));
    SocketChannel accepted = serverChannel.accept();
    int before = ConnectionHandler.peerInHandshakes.size();
    handler.setupAcceptedChannel(accepted);
    if (ConnectionHandler.peerInHandshakes.size() > before) {
      created.add(ConnectionHandler.peerInHandshakes.get(before));
    }
    return accepted;
  }
}
