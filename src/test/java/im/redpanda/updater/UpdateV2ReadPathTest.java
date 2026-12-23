package im.redpanda.updater;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.Command;
import im.redpanda.core.UpdateRecord;
import im.redpanda.crypto.policy.UpdateStatement;
import im.redpanda.crypto.suite.Protocol23Suites;
import im.redpanda.identity.NodeId;
import im.redpanda.transport.ByteBufferPool;
import im.redpanda.transport.GcmFramedStreams;
import im.redpanda.transport.InboundCommandProcessor;
import im.redpanda.transport.Peer;
import im.redpanda.transport.PeerTestSupport;
import java.io.File;
import java.nio.ByteBuffer;
import java.util.Random;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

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

    send(frame, peer);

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
      release(peer, received);
    }
  }

  @TempDir File directory;

  /** The limit itself, from the ciphertext through the command loop to the installed file. */
  @Test
  void theLargestFileIsInstalled() throws Exception {
    byte[] file = new byte[UpdateStatement.MAX_FILE_BYTES];
    new Random(2).nextBytes(file);
    UpdateRecord record =
        UpdateV2Rig.record(UpdateStatement.Artifact.NODE_JAR, UpdateV2Rig.TS, file);
    try (UpdateV2Rig rig = new UpdateV2Rig(directory)) {
      UpdateV2Rig.Node node = rig.receiver("b");
      Peer peer = node.connect();
      node.receive(
          peer,
          UpdateV2Codec.offer(
              1,
              UpdateV2Rig.PROFILE,
              UpdateV2Rig.TS,
              record.getDigest(),
              record.getSignatureBlock()));

      send(UpdateV2Codec.answer(1, UpdateV2Rig.PROFILE, UpdateV2Rig.TS, file), peer);
      ByteBuffer received = PeerTestSupport.readBuffer(peer);
      try {
        node.use();
        new InboundCommandProcessor(node.context).loopCommands(peer, received, true);

        assertThat(received.position()).isZero();
        assertThat(node.install).hasBinaryContent(file);
        assertThat(rig.awaitRestart()).isTrue();
      } finally {
        release(peer, received);
      }
    }
  }

  /** Encrypts the frame and decrypts it into the read buffer of the peer, as a connection does. */
  private static void send(ByteBuffer frame, Peer peer) throws Exception {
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
  }

  /** Does not leave 40 MiB idle in the pool of this test fork. */
  private static void release(Peer peer, ByteBuffer received) throws Exception {
    PeerTestSupport.setReadBuffer(peer, null);
    received.clear();
    ByteBufferPool.getPool().invalidateObject(received.capacity(), received);
  }
}
