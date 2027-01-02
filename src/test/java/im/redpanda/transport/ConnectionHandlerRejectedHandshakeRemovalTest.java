package im.redpanda.transport;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.Command;
import im.redpanda.core.ServerContext;
import im.redpanda.identity.NodeId;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * T211: a handshake the node rejects (a public key that does not belong to the announced
 * KademliaId, a malformed public key, a degenerate ephemeral key) leaves the list of handshakes in
 * progress in the same selector event that closes its socket, instead of waiting for the reaper.
 */
class ConnectionHandlerRejectedHandshakeRemovalTest {

  @RegisterExtension final ClosedHandlers handlers = new ClosedHandlers();

  static {
    java.security.Security.addProvider(new org.bouncycastle.jce.provider.BouncyCastleProvider());
  }

  private interface Scenario {
    /** Writes the client's bytes; returns whether the handshake should still be in progress. */
    boolean run(PeerInHandshake peerInHandshake, NodeId peerIdentity, SocketChannel client)
        throws Exception;
  }

  @Test
  void aPublicKeyOfAnotherIdentityRemovesTheHandshakeAtOnce() throws Exception {
    runScenario(
        (peerInHandshake, peerIdentity, client) -> {
          write(client, Command.SEND_PUBLIC_KEY, NodeId.generateWithSimpleKey().exportPublic());
          return false;
        });
  }

  @Test
  void aMalformedPublicKeyRemovesTheHandshakeAtOnce() throws Exception {
    runScenario(
        (peerInHandshake, peerIdentity, client) -> {
          write(client, Command.SEND_PUBLIC_KEY, new byte[NodeId.PUBLIC_KEYLEN]);
          return false;
        });
  }

  @Test
  void aDegenerateEphemeralKeyRemovesTheHandshakeAtOnce() throws Exception {
    runScenario(
        (peerInHandshake, peerIdentity, client) -> {
          peerInHandshake.setNodeId(NodeId.importPublic(peerIdentity.exportPublic()));
          peerInHandshake.setStatus(-1);
          write(client, Command.ACTIVATE_ENCRYPTION, new byte[32]); // small-order X25519 point
          return false;
        });
  }

  /** Control: a handshake that goes on stays in the list. */
  @Test
  void theMatchingPublicKeyKeepsTheHandshakeInProgress() throws Exception {
    runScenario(
        (peerInHandshake, peerIdentity, client) -> {
          write(client, Command.SEND_PUBLIC_KEY, peerIdentity.exportPublic());
          return true;
        });
  }

  private static void write(SocketChannel client, byte command, byte[] payload) throws Exception {
    ByteBuffer buffer = ByteBuffer.allocate(1 + payload.length);
    buffer.put(command).put(payload).flip();
    while (buffer.hasRemaining()) {
      client.write(buffer);
    }
  }

  /**
   * An accepted connection whose 30-byte handshake was parsed (identity known, status 1), with one
   * selector event for the bytes the scenario writes.
   */
  private void runScenario(Scenario scenario) throws Exception {
    ByteBufferPool.init();
    ConnectionHandler handler =
        handlers.add(new ConnectionHandler(ServerContext.buildDefaultServerContext(), false));

    try (ServerSocketChannel serverChannel = ServerSocketChannel.open();
        Selector selector = Selector.open()) {
      serverChannel.bind(new InetSocketAddress("127.0.0.1", 0));
      try (SocketChannel client = SocketChannel.open(serverChannel.getLocalAddress())) {
        SocketChannel accepted = serverChannel.accept();
        accepted.configureBlocking(false);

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
        handler.addPeerInHandshake(peerInHandshake);

        try {
          boolean stillInProgress = scenario.run(peerInHandshake, peerIdentity, client);

          assertThat(selector.select(10_000)).isPositive();
          selector.selectedKeys().clear();
          HandshakeTestSupport.handleHandshakeEvent(handler, key);

          assertThat(accepted.isOpen()).isEqualTo(stillInProgress);
          if (stillInProgress) {
            assertThat(handler.peerInHandshakes).contains(peerInHandshake);
          } else {
            assertThat(handler.peerInHandshakes).doesNotContain(peerInHandshake);
          }
        } finally {
          key.cancel();
          handler.removePeerInHandshake(peerInHandshake);
          accepted.close();
        }
      }
    }
  }
}
