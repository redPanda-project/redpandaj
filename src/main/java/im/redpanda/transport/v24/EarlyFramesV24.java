package im.redpanda.transport.v24;

import im.redpanda.crypto.suite.HandshakeLimits;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Optional;

/**
 * The traffic frames an accepting node holds while it waits for the bundle of the dialer
 * (SPEC-crypto-agility §4.2): headers and bodies as on the wire, unopened, one after another in one
 * byte buffer that grows with what arrives, up to the registry value. Not thread-safe.
 */
final class EarlyFramesV24 {

  /** Most bytes held, headers included. */
  static final int LIMIT = HandshakeLimits.STANDARD.earlyFramesMaxBytes();

  private static final byte[] EMPTY = new byte[0];

  private byte[] buffer = EMPTY;

  /** The bytes held, and how many of them are handed out again. */
  private int end;

  private int handedOut;

  /** Whether a frame with a body of this length still fits. */
  boolean holds(long length) {
    return length <= LIMIT - end - FrameReaderV24.HEADER_LENGTH;
  }

  /** Appends a frame that {@link #holds} has room for. */
  void add(FrameReaderV24.Frame frame) {
    byte[] bytes = HandshakeCodecV24.frame(frame.type(), frame.body());
    int needed = end + bytes.length;
    if (needed > buffer.length) {
      buffer = Arrays.copyOf(buffer, Math.min(LIMIT, Math.max(needed, 2 * buffer.length)));
    }
    ByteBuffer.wrap(buffer, end, bytes.length).put(bytes);
    end = needed;
  }

  /** The next held frame in the order of arrival; the buffer is released with the last one. */
  Optional<FrameReaderV24.Frame> poll() {
    if (handedOut == end) {
      clear();
      return Optional.empty();
    }
    ByteBuffer rest = ByteBuffer.wrap(buffer, handedOut, end - handedOut);
    byte type = rest.get();
    byte[] body = new byte[rest.getInt()];
    rest.get(body);
    handedOut = rest.position();
    if (handedOut == end) {
      clear();
    }
    return Optional.of(new FrameReaderV24.Frame(type, body));
  }

  /** Drops what is held and releases the buffer. */
  void clear() {
    buffer = EMPTY;
    end = 0;
    handedOut = 0;
  }

  int capacity() {
    return buffer.length;
  }
}
