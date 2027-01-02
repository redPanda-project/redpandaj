package im.redpanda.transport;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import im.redpanda.core.ServerContext;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.NodeId;
import java.nio.channels.Selector;
import java.nio.channels.SocketChannel;
import java.security.Security;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

class PeerInHandshakeTest {

  @RegisterExtension final ClosedHandlers handlers = new ClosedHandlers();

  private final ConnectionHandler handler =
      handlers.add(new ConnectionHandler(new ServerContext(), false));

  static {
    Security.addProvider(new org.bouncycastle.jce.provider.BouncyCastleProvider());
  }

  @Test
  void hasPublicKey() {
    Peer peerWithPublicKey = new Peer("ip", 0);
    peerWithPublicKey.setNodeId(new NodeId());
    PeerInHandshake phWithPublicKey = new PeerInHandshake("ip", peerWithPublicKey, null);

    assertTrue(phWithPublicKey.hasPublicKey());

    Peer peerWithoutPublicKey = new Peer("ip", 0);
    PeerInHandshake phWithoutPublicKey = new PeerInHandshake("ip", peerWithoutPublicKey, null);

    assertFalse(phWithoutPublicKey.hasPublicKey());

    Peer peerWithoutPublicKey2 = new Peer("ip", 0);
    peerWithoutPublicKey2.setNodeId(new NodeId(new KademliaId()));
    PeerInHandshake phWithoutPublicKey2 = new PeerInHandshake("ip", peerWithoutPublicKey2, null);

    assertFalse(phWithoutPublicKey2.hasPublicKey());
  }

  /**
   * Regression for M4 (bug hunt 2026-07-26): when the registration of a freshly opened outgoing
   * channel fails, {@code addConnection} used to call {@code peer.disconnect(...)}, which closes
   * {@code peer.socketChannel} — still null at that point, since the channel is only handed over to
   * the Peer once the handshake completed. The channel that actually failed to register stayed open
   * forever.
   */
  @Test
  void addConnection_closesItsOwnChannelWhenRegistrationFails() throws Exception {
    Selector originalSelector = handler.selector;
    Selector closedSelector = Selector.open();
    closedSelector.close();

    SocketChannel channel = SocketChannel.open();
    Peer peer = new Peer("127.0.0.1", 1234);
    PeerInHandshake peerInHandshake = new PeerInHandshake("127.0.0.1", peer, channel);

    handler.selector = closedSelector;
    try {
      // registering with a closed selector fails; the exception itself may propagate, but the
      // channel must not survive it
      Throwable thrown = catchThrowable(() -> peerInHandshake.addConnection(handler, false));

      assertThat(thrown).isNotNull();
      assertThat(channel.isOpen()).isFalse();
    } finally {
      handler.selector = originalSelector;
      channel.close();
    }
  }

  /**
   * Regression for T68 (a): {@code addConnection} used to return void, so {@code
   * OutboundHandler.connectTo} reported success even when the registration had failed and the peer
   * had already been disconnected again — {@code run()}'s {@code newConnections += 5} backoff
   * pacing therefore never fired for those attempts.
   */
  @Test
  void addConnection_returnsFalseWhenRegistrationFails() throws Exception {
    SocketChannel channel = SocketChannel.open();
    channel.close(); // configureBlocking() on a closed channel throws ClosedChannelException

    Peer peer = new Peer("127.0.0.1", 1234);
    PeerInHandshake peerInHandshake = new PeerInHandshake("127.0.0.1", peer, channel);

    assertFalse(peerInHandshake.addConnection(handler, false));
  }

  @Test
  void addConnection_returnsTrueWhenRegistrationSucceeds() throws Exception {
    SocketChannel channel = SocketChannel.open();
    Peer peer = new Peer("127.0.0.1", 1234);
    PeerInHandshake peerInHandshake = new PeerInHandshake("127.0.0.1", peer, channel);

    try {
      assertTrue(peerInHandshake.addConnection(handler, false));
    } finally {
      if (peerInHandshake.getKey() != null) {
        peerInHandshake.getKey().cancel();
      }
      channel.close();
    }
  }
}
