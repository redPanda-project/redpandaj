package im.redpanda.updater;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.Command;
import im.redpanda.core.ServerContext;
import im.redpanda.identity.NodeId;
import im.redpanda.ops.Settings;
import im.redpanda.transport.InboundCommandProcessor;
import im.redpanda.transport.Peer;
import im.redpanda.transport.PeerTestSupport;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executor;
import org.junit.jupiter.api.Test;

class UpdateV2MarkerTest {

  /** A node without update format v2 reads the marker as a timestamp and does nothing with it. */
  @Test
  void aNodeWithoutVersion2DiscardsTheMarker() {
    ServerContext context = ServerContext.buildDefaultServerContext();
    Peer peer = new Peer("127.0.0.1", 1234, new NodeId());
    peer.setConnected(true);
    ByteBuffer sent = PeerTestSupport.initWriteBuffer(peer, 64);
    ByteBuffer read = ByteBuffer.allocate(8).putLong(UpdateV2Codec.V2_MARKER).flip();
    List<Runnable> tasks = new ArrayList<>();
    Executor pool = UpdateTransfer.updateTaskPool;
    boolean loadUpdates = Settings.loadUpdates;
    UpdateTransfer.updateTaskPool = tasks::add;
    Settings.loadUpdates = true;
    try {
      int consumed =
          new InboundCommandProcessor(context)
              .parseCommand(Command.UPDATE_ANSWER_TIMESTAMP, read, peer);

      assertThat(consumed).isEqualTo(9);
      assertThat(tasks).isEmpty();
      assertThat(sent.position()).isZero();
      assertThat(peer.isConnected()).isTrue();
    } finally {
      UpdateTransfer.updateTaskPool = pool;
      Settings.loadUpdates = loadUpdates;
    }
  }
}
