package im.redpanda.updater;

import im.redpanda.core.Command;
import im.redpanda.crypto.policy.UpdateStatement;
import im.redpanda.crypto.policy.UpdateVerifier;
import java.nio.ByteBuffer;
import java.util.Optional;

/**
 * The frames of {@link Command#UPDATE_V2_OFFER}, {@link Command#UPDATE_V2_REQUEST} and {@link
 * Command#UPDATE_V2_ANSWER}, big-endian.
 *
 * <p>Protocol 24 takes type and body apart, {@link #body}, and sends the file of an answer in
 * parts, {@link #part}: {@code u8 artifact, u16 profile, u64 ts, u32 fileLen, u32 offset}, then at
 * most {@link #PART_BYTES} of the file. The parts of a file follow each other from offset 0 without
 * a gap, each of {@link #PART_BYTES} but the last, which holds the rest.
 *
 * <p>Building returns a buffer ready to be sent, command byte included. Reading takes a buffer
 * positioned behind the command byte and never moves its position. It reports a {@link Head} as
 * soon as the head is there, which says nothing about the body: a command handler returns 0 until
 * {@link Head#isComplete} holds, and then {@link Head#consumed}.
 */
final class UpdateV2Codec {

  /**
   * Timestamp of an {@link Command#UPDATE_ANSWER_TIMESTAMP} that announces that the sender
   * understands update format v2. A node that does not know the value discards it without any
   * effect: it is negative, so it is below every update floor (nothing is requested) and not in the
   * future (no warning).
   */
  static final long V2_MARKER = 0x8000_0000_0000_0002L;

  /** {@code u8 artifact, u16 profile, u64 ts}: the start of all three frames. */
  static final int REQUEST_BYTES = 1 + 2 + 8;

  static final int OFFER_HEAD_BYTES = REQUEST_BYTES + UpdateStatement.DIGEST_LENGTH + 4;

  static final int ANSWER_HEAD_BYTES = REQUEST_BYTES + 4;

  static final int PART_HEAD_BYTES = ANSWER_HEAD_BYTES + 4;

  /** The most of the file in one part; the frame stays within the limit of protocol 24. */
  static final int PART_BYTES = 60 * 1024;

  /** What reading found at the position of the buffer. */
  sealed interface Read {}

  /** The head has not arrived completely. */
  record Incomplete() implements Read {}

  /** A head that was read; the body behind it may still be on its way. */
  sealed interface Head extends Read {

    /**
     * The bytes of the whole frame including its command byte: what the handler of a command
     * returns once it has taken the frame.
     */
    int consumed();

    /**
     * Whether head and body have arrived behind the command byte, at the position of {@code in}.
     */
    default boolean isComplete(ByteBuffer in) {
      return in.remaining() >= consumed() - 1;
    }
  }

  /** A length outside its limits. */
  record Invalid(String reason) implements Read {}

  record Offer(int artifact, int profile, long timestamp, byte[] digest, int blockLength)
      implements Head {
    @Override
    public int consumed() {
      return 1 + OFFER_HEAD_BYTES + blockLength;
    }
  }

  record Request(int artifact, int profile, long timestamp) implements Head {
    @Override
    public int consumed() {
      return 1 + REQUEST_BYTES;
    }
  }

  record Answer(int artifact, int profile, long timestamp, int fileLength) implements Head {
    @Override
    public int consumed() {
      return 1 + ANSWER_HEAD_BYTES + fileLength;
    }
  }

  /** One part of the file of an answer of protocol 24. */
  record Part(int artifact, int profile, long timestamp, int fileLength, int offset, byte[] data) {}

  private UpdateV2Codec() {}

  /** The body of a built frame: all behind its command byte. */
  static byte[] body(ByteBuffer frame) {
    byte[] body = new byte[frame.remaining() - 1];
    frame.slice(frame.position() + 1, body.length).get(body);
    return body;
  }

  static byte[] part(
      int artifact, int profile, long timestamp, int fileLength, int offset, ByteBuffer data) {
    requireLength(data.remaining(), PART_BYTES);
    requireLength(fileLength, UpdateStatement.MAX_FILE_BYTES);
    ByteBuffer frame =
        start(Command.UPDATE_V2_ANSWER, PART_HEAD_BYTES + data.remaining(), artifact, profile);
    return body(frame.putLong(timestamp).putInt(fileLength).putInt(offset).put(data).flip());
  }

  /** Empty for a body that is no part: a length outside its limits. */
  static Optional<Part> readPart(byte[] body) {
    int length = body.length - PART_HEAD_BYTES;
    if (!within(length, PART_BYTES)) {
      return Optional.empty();
    }
    ByteBuffer head = ByteBuffer.wrap(body);
    int artifact = Byte.toUnsignedInt(head.get());
    int profile = Short.toUnsignedInt(head.getShort());
    long timestamp = head.getLong();
    int fileLength = head.getInt();
    int offset = head.getInt();
    if (!within(fileLength, UpdateStatement.MAX_FILE_BYTES)) {
      return Optional.empty();
    }
    byte[] data = new byte[length];
    head.get(data);
    return Optional.of(new Part(artifact, profile, timestamp, fileLength, offset, data));
  }

  static ByteBuffer offer(int artifact, int profile, long timestamp, byte[] digest, byte[] block) {
    if (digest.length != UpdateStatement.DIGEST_LENGTH) {
      throw new IllegalArgumentException("digest of " + digest.length + " bytes");
    }
    requireLength(block.length, UpdateVerifier.MAX_SIGNATURE_BLOCK_BYTES);
    ByteBuffer frame =
        start(Command.UPDATE_V2_OFFER, OFFER_HEAD_BYTES + block.length, artifact, profile);
    return frame.putLong(timestamp).put(digest).putInt(block.length).put(block).flip();
  }

  static ByteBuffer request(int artifact, int profile, long timestamp) {
    ByteBuffer frame = start(Command.UPDATE_V2_REQUEST, REQUEST_BYTES, artifact, profile);
    return frame.putLong(timestamp).flip();
  }

  static ByteBuffer answer(int artifact, int profile, long timestamp, byte[] file) {
    requireLength(file.length, UpdateStatement.MAX_FILE_BYTES);
    ByteBuffer frame =
        start(Command.UPDATE_V2_ANSWER, ANSWER_HEAD_BYTES + file.length, artifact, profile);
    return frame.putLong(timestamp).putInt(file.length).put(file).flip();
  }

  static Read readOffer(ByteBuffer in) {
    if (in.remaining() < OFFER_HEAD_BYTES) {
      return new Incomplete();
    }
    ByteBuffer head = in.slice();
    int artifact = Byte.toUnsignedInt(head.get());
    int profile = Short.toUnsignedInt(head.getShort());
    long timestamp = head.getLong();
    byte[] digest = new byte[UpdateStatement.DIGEST_LENGTH];
    head.get(digest);
    int length = head.getInt();
    if (!within(length, UpdateVerifier.MAX_SIGNATURE_BLOCK_BYTES)) {
      return new Invalid("signature block length " + length);
    }
    return new Offer(artifact, profile, timestamp, digest, length);
  }

  static Read readRequest(ByteBuffer in) {
    if (in.remaining() < REQUEST_BYTES) {
      return new Incomplete();
    }
    ByteBuffer head = in.slice();
    return new Request(
        Byte.toUnsignedInt(head.get()), Short.toUnsignedInt(head.getShort()), head.getLong());
  }

  static Read readAnswer(ByteBuffer in) {
    if (in.remaining() < ANSWER_HEAD_BYTES) {
      return new Incomplete();
    }
    ByteBuffer head = in.slice();
    int artifact = Byte.toUnsignedInt(head.get());
    int profile = Short.toUnsignedInt(head.getShort());
    long timestamp = head.getLong();
    int length = head.getInt();
    if (!within(length, UpdateStatement.MAX_FILE_BYTES)) {
      return new Invalid("file length " + length);
    }
    return new Answer(artifact, profile, timestamp, length);
  }

  private static ByteBuffer start(byte command, int frameLength, int artifact, int profile) {
    if (artifact < 0 || artifact > 0xFF) {
      throw new IllegalArgumentException("artifact " + artifact);
    }
    if (profile < 0 || profile > 0xFFFF) {
      throw new IllegalArgumentException("profile " + profile);
    }
    return ByteBuffer.allocate(1 + frameLength)
        .put(command)
        .put((byte) artifact)
        .putShort((short) profile);
  }

  private static boolean within(int length, int max) {
    return length >= 1 && length <= max;
  }

  private static void requireLength(int length, int max) {
    if (!within(length, max)) {
      throw new IllegalArgumentException("length " + length + " outside 1.." + max);
    }
  }
}
