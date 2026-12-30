package im.redpanda.updater;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.Command;
import im.redpanda.crypto.suite.Protocol23Suites;
import im.redpanda.identity.NodeId;
import im.redpanda.transport.ByteBufferPool;
import im.redpanda.transport.GcmFramedStreams;
import im.redpanda.transport.Peer;
import im.redpanda.transport.PeerTestSupport;
import java.nio.ByteBuffer;
import org.junit.jupiter.api.Test;

/** The largest update content of commands 12 and 16 arrives completely in the read buffer. */
class UpdateContentReadPathTest {

  /** Size of the ciphertext buffer of a reader thread. */
  private static final int SOCKET_READ_BYTES = 50 * 1024;

  static {
    ByteBufferPool.init();
  }

  @Test
  void theLargestAcceptedContentLeavesNoCiphertextBehind() throws Exception {
    int size = UpdateTransfer.MAX_CONTENT_BYTES;
    ByteBuffer frame = ByteBuffer.allocate(1 + 8 + 4 + NodeId.SIGNATURE_LEN + size);
    frame.put(Command.UPDATE_ANSWER_CONTENT).putLong(42L).putInt(size);
    frame.put(new byte[NodeId.SIGNATURE_LEN]).put(new byte[size]).flip();
    Peer peer = new Peer("127.0.0.1", 59558, new NodeId());
    byte[] key = new byte[32];
    peer.setPeerChiperStreams(new GcmFramedStreams(Protocol23Suites.link().aead(), key, key));

    ByteBuffer socket = ByteBuffer.allocate(SOCKET_READ_BYTES);
    while (frame.hasRemaining()) {
      peer.getPeerChiperStreams().encrypt(frame, socket);
      if (PeerTestSupport.readBuffer(peer) == null) {
        PeerTestSupport.setReadBuffer(peer, ByteBufferPool.borrowObject(socket.position()));
      }
      peer.decryptInputData(socket);
    }

    ByteBuffer received = PeerTestSupport.readBuffer(peer);
    try {
      assertThat(peer.getPeerChiperStreams().pendingDecryptBytes())
          .as("ciphertext that did not fit into the read buffer")
          .isZero();
      assertThat(received.position()).isEqualTo(1 + 8 + 4 + NodeId.SIGNATURE_LEN + size);
    } finally {
      PeerTestSupport.setReadBuffer(peer, null);
      received.clear();
      ByteBufferPool.getPool().invalidateObject(received.capacity(), received);
    }
  }
}
