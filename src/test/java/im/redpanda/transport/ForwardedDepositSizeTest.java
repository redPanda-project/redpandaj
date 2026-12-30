package im.redpanda.transport;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.ByteString;
import im.redpanda.core.Command;
import im.redpanda.core.ServerContext;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.NodeId;
import im.redpanda.proto.FlaschenpostPut;
import im.redpanda.routing.GMType;
import java.nio.ByteBuffer;
import org.junit.jupiter.api.Test;

/**
 * Of a garlic message without oh_id up to 256 KiB of content are passed on; a larger one is dropped
 * and the connection stays.
 */
class ForwardedDepositSizeTest {

  static {
    ByteBufferPool.init();
  }

  private final ServerContext context = ServerContext.buildDefaultServerContext();

  /** A well-formed garlic message of {@code size} bytes for {@code destination}. */
  private static byte[] garlic(KademliaId destination, int size) {
    ByteBuffer buffer = ByteBuffer.allocate(size);
    buffer.put(GMType.GARLIC_MESSAGE.getId()).putInt(size - 5).put(destination.getBytes());
    buffer.put(new byte[12 + 32]); // nonce and ephemeral key
    buffer.putInt(buffer.remaining() - 4);
    return buffer.array();
  }

  private Peer target() {
    Peer target = new Peer("127.0.0.1", 4321, new NodeId());
    target.setConnected(true);
    PeerTestSupport.initWriteBuffer(target, 300 * 1024);
    context.getPeerList().add(target);
    return target;
  }

  private Peer deliver(byte[] content) {
    byte[] payload =
        FlaschenpostPut.newBuilder().setContent(ByteString.copyFrom(content)).build().toByteArray();
    ByteBuffer frame = ByteBuffer.allocate(4 + payload.length);
    frame.putInt(payload.length).put(payload).flip();
    Peer sender = new Peer("127.0.0.1", 1234);
    sender.setConnected(true);
    new InboundCommandProcessor(context).parseCommand(Command.FLASCHENPOST_PUT, frame, sender);
    return sender;
  }

  private int forwarded(int size) {
    Peer target = target();
    Peer sender = deliver(garlic(target.getKademliaId(), size));
    assertThat(sender.isConnected()).as("sender of %s bytes", size).isTrue();
    return PeerTestSupport.writeBuffer(target).position();
  }

  @Test
  void aLargeForwardedMessageIsDroppedWithoutDisconnect() {
    assertThat(forwarded(300 * 1024)).isZero();
    assertThat(forwarded(256 * 1024 + 1)).isZero();
  }

  @Test
  void aMessageUpToTheLimitIsStillForwarded() {
    assertThat(forwarded(200 * 1024)).isGreaterThan(200 * 1024);
    assertThat(forwarded(256 * 1024)).isGreaterThan(256 * 1024);
  }
}
