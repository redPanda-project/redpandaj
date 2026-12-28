package im.redpanda.mailbox;

import im.redpanda.core.ServerContext;
import java.nio.ByteBuffer;

/**
 * The return path a sender chose for an answer: a {@link ReturnPath} on protocol 23, a {@link
 * ReturnPathV24} on protocol 24. A node reads only the block of the protocol it runs.
 */
public sealed interface AckPath permits ReturnPath, ReturnPathV24 {

  /** The block in its wire format. */
  byte[] serialize();

  /** Parses a block from the buffer's current position; {@code null} if it cannot be read. */
  static AckPath parse(ServerContext serverContext, ByteBuffer buffer) {
    if (!serverContext.isProtocol24()) {
      return ReturnPath.parse(buffer);
    }
    return serverContext.getSuiteRegistry() == null
        ? null
        : ReturnPathV24.parse(serverContext.getSuiteRegistry(), buffer);
  }

  /** Like {@link #parse}, but the array has to hold exactly one block. */
  static AckPath parseExact(ServerContext serverContext, byte[] serialized) {
    ByteBuffer buffer = ByteBuffer.wrap(serialized);
    AckPath path = parse(serverContext, buffer);
    return path != null && !buffer.hasRemaining() ? path : null;
  }

  /** Size of the largest block, to bound an input before it is copied. */
  static int maxSerializedLength(ServerContext serverContext) {
    return serverContext.isProtocol24()
        ? ReturnPathV24.MAX_SERIALIZED_LEN
        : ReturnPath.MAX_SERIALIZED_LEN;
  }
}
