package im.redpanda.transport.v24;

import java.nio.ByteBuffer;
import java.util.Optional;

/**
 * Cuts a byte stream into protocol-24 frames, one per call of {@link #next}. Type and length are
 * judged as soon as the header is there, before the body is waited for; the next header is judged
 * only by the next call, after the caller has processed the frame before it. Holds no more than the
 * bytes it was fed and has not handed out yet, in a buffer at most twice their size. {@link #feed}
 * has no limit of its own: the caller calls {@link #next} until it returns empty before it feeds
 * again. Not thread-safe.
 */
public final class FrameReaderV24 {

  /** {@code u8(type) ‖ u32(length)}. */
  public static final int HEADER_LENGTH = 5;

  /** One frame; the body is as on the wire. */
  public record Frame(byte type, byte[] body) {

    public Frame {
      body = body.clone();
    }

    @Override
    public byte[] body() {
      return body.clone();
    }
  }

  /** The frame types the caller expects next. */
  @FunctionalInterface
  public interface Accepts {
    boolean type(byte type);
  }

  /** The smallest acceptable length by type: plaintext frames may stand between encrypted ones. */
  @FunctionalInterface
  public interface MinimumLength {
    int of(byte type);
  }

  /** The largest acceptable length by type, where it depends on who sends. */
  @FunctionalInterface
  public interface MaximumLength {
    int of(byte type);
  }

  /** Whether the caller can still keep a frame of this type and length. */
  @FunctionalInterface
  public interface Room {
    boolean holds(byte type, long length);
  }

  private ByteBuffer buffer = ByteBuffer.allocate(0);
  private int start;
  private HandshakeFailureV24 failure;

  /**
   * Adds received bytes. After a rejection they are dropped. The caller bounds the buffer by taking
   * out every complete frame with {@link #next} before the next call.
   */
  public void feed(byte[] bytes) {
    if (failure != null) {
      return;
    }
    if (buffer.remaining() < bytes.length) {
      int pending = buffered();
      ByteBuffer larger = ByteBuffer.allocate(Math.max(pending + bytes.length, 2 * pending));
      larger.put(buffer.array(), start, pending);
      buffer = larger;
      start = 0;
    }
    buffer.put(bytes);
  }

  /**
   * The next frame, or empty if it is not complete yet.
   *
   * @param accepts the types acceptable now
   * @param minimumLength the smallest acceptable length: the tag length for an encrypted frame
   * @throws HandshakeRejectedV24 if the header is not acceptable; the reader stays unusable
   */
  public Optional<Frame> next(Accepts accepts, int minimumLength) throws HandshakeRejectedV24 {
    return next(accepts, type -> minimumLength);
  }

  /** As {@link #next(Accepts, int)}, with the smallest length given by the type. */
  public Optional<Frame> next(Accepts accepts, MinimumLength minimumLength)
      throws HandshakeRejectedV24 {
    return next(accepts, minimumLength, (type, length) -> true);
  }

  /**
   * As {@link #next(Accepts, MinimumLength)}, for a caller that keeps frames: one it has no room
   * for is rejected at its header.
   */
  public Optional<Frame> next(Accepts accepts, MinimumLength minimumLength, Room room)
      throws HandshakeRejectedV24 {
    return next(accepts, minimumLength, FrameTypeV24::maxLength, room);
  }

  /** As {@link #next(Accepts, int)}, with the largest length of the caller. */
  public Optional<Frame> next(Accepts accepts, int minimumLength, MaximumLength maximumLength)
      throws HandshakeRejectedV24 {
    return next(accepts, type -> minimumLength, maximumLength, (type, length) -> true);
  }

  private Optional<Frame> next(
      Accepts accepts, MinimumLength minimumLength, MaximumLength maximumLength, Room room)
      throws HandshakeRejectedV24 {
    if (failure != null) {
      throw new HandshakeRejectedV24(failure);
    }
    if (buffered() < HEADER_LENGTH) {
      return Optional.empty();
    }
    byte type = buffer.get(start);
    long length = Integer.toUnsignedLong(buffer.getInt(start + 1));
    if (!accepts.type(type)) {
      throw reject(HandshakeFailureV24.UNEXPECTED_TYPE);
    }
    if (length > maximumLength.of(type)) {
      throw reject(HandshakeFailureV24.FRAME_TOO_LONG);
    }
    if (length < minimumLength.of(type)) {
      throw reject(HandshakeFailureV24.FRAME_TOO_SHORT);
    }
    if (!room.holds(type, length)) {
      throw reject(HandshakeFailureV24.EARLY_FRAMES_TOO_LONG);
    }
    if (buffered() - HEADER_LENGTH < length) {
      return Optional.empty();
    }
    byte[] body = new byte[(int) length];
    buffer.get(start + HEADER_LENGTH, body);
    start += HEADER_LENGTH + body.length;
    release();
    return Optional.of(new Frame(type, body));
  }

  /** The bytes fed and not handed out yet. */
  int buffered() {
    return buffer.position() - start;
  }

  int capacity() {
    return buffer.capacity();
  }

  /** Gives back the capacity that a handed out frame has left mostly unused. */
  private void release() {
    int pending = buffered();
    if (buffer.capacity() > 2 * pending) {
      ByteBuffer smaller = ByteBuffer.allocate(pending);
      smaller.put(buffer.array(), start, pending);
      buffer = smaller;
      start = 0;
    }
  }

  private void drop() {
    buffer = ByteBuffer.allocate(0);
    start = 0;
  }

  private HandshakeRejectedV24 reject(HandshakeFailureV24 reason) {
    failure = reason;
    drop();
    return new HandshakeRejectedV24(reason);
  }
}
