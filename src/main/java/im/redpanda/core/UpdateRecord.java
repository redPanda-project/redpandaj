package im.redpanda.core;

import java.io.IOException;
import java.nio.ByteBuffer;
import lombok.AllArgsConstructor;
import lombok.Getter;

/**
 * The signature of an artifact in update format v2, as the settings keep it: {@code u16 profile ‖
 * u64 timestamp ‖ 64 bytes digest ‖ signature block}, big-endian. The arrays are not copied.
 */
@Getter
@AllArgsConstructor
public final class UpdateRecord {

  private static final int DIGEST_BYTES = 64;
  private static final int HEAD_BYTES = 2 + 8 + DIGEST_BYTES;
  private static final int MAX_BLOCK_BYTES = 64 * 1024;

  private final int rootProfile;
  private final long timestamp;
  private final byte[] digest;
  private final byte[] signatureBlock;

  byte[] encode() {
    return ByteBuffer.allocate(HEAD_BYTES + signatureBlock.length)
        .putShort((short) rootProfile)
        .putLong(timestamp)
        .put(digest)
        .put(signatureBlock)
        .array();
  }

  static UpdateRecord decode(byte[] encoded) throws IOException {
    int blockLength = encoded.length - HEAD_BYTES;
    if (blockLength < 1 || blockLength > MAX_BLOCK_BYTES) {
      throw new IOException("an update record of " + encoded.length + " bytes");
    }
    ByteBuffer in = ByteBuffer.wrap(encoded);
    int profile = Short.toUnsignedInt(in.getShort());
    long timestamp = in.getLong();
    byte[] digest = new byte[DIGEST_BYTES];
    in.get(digest);
    byte[] block = new byte[blockLength];
    in.get(block);
    return new UpdateRecord(profile, timestamp, digest, block);
  }
}
