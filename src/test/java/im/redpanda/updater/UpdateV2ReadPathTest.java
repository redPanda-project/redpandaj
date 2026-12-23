package im.redpanda.updater;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.Command;
import im.redpanda.crypto.policy.UpdateStatement;
import im.redpanda.crypto.suite.Protocol23Suites;
import im.redpanda.identity.NodeId;
import im.redpanda.transport.ByteBufferPool;
import im.redpanda.transport.GcmFramedStreams;
import im.redpanda.transport.Peer;
import im.redpanda.transport.PeerTestSupport;
import java.nio.ByteBuffer;
import java.util.Random;
import org.junit.jupiter.api.Test;

class UpdateV2ReadPathTest {

  /** Size of the ciphertext buffer of a reader thread. */
  private static final int SOCKET_READ_BYTES = 50 * 1024;

  static {
    ByteBufferPool.init();
  }

  @Test
  void anAnswerWithTheLargestFileArrivesCompletelyInTheReadBuffer() throws Exception {
    byte[] file = new byte[UpdateStatement.MAX_FILE_BYTES];
    new Random(1).nextBytes(file);
    ByteBuffer frame = UpdateV2Codec.answer(1, 0x8001, 42, file);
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
      received.flip();
      assertThat(received.get()).isEqualTo(Command.UPDATE_V2_ANSWER);
      UpdateV2Codec.Answer answer = (UpdateV2Codec.Answer) UpdateV2Codec.readAnswer(received);
      assertThat(answer)
          .isEqualTo(new UpdateV2Codec.Answer(1, 0x8001, 42, UpdateStatement.MAX_FILE_BYTES));
      assertThat(answer.isComplete(received)).isTrue();
      assertThat(received.remaining()).isEqualTo(answer.consumed() - 1);
      assertThat(
              received.slice(
                  received.position() + UpdateV2Codec.ANSWER_HEAD_BYTES, answer.fileLength()))
          .isEqualTo(ByteBuffer.wrap(file));
    } finally {
      // do not leave 40 MiB idle in the pool of this test fork
      PeerTestSupport.setReadBuffer(peer, null);
      received.clear();
      ByteBufferPool.getPool().invalidateObject(received.capacity(), received);
    }
  }
}
