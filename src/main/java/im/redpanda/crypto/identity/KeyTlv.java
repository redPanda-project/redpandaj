package im.redpanda.crypto.identity;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.PublicKey;
import java.nio.ByteBuffer;
import java.util.List;

/**
 * The encoding of a typed key set (SPEC-crypto-agility §3.1): for each key {@code u16(alg_id) ||
 * u16(len) || key}. The order of the keys is the caller's.
 */
final class KeyTlv {

  static final int ENTRY_HEADER_LENGTH = AlgId.ENCODED_LENGTH + Short.BYTES;

  private KeyTlv() {}

  static byte[] encode(List<PublicKey> keys) {
    int length = 0;
    for (PublicKey key : keys) {
      length += ENTRY_HEADER_LENGTH + key.length();
    }
    ByteBuffer buffer = ByteBuffer.allocate(length);
    for (PublicKey key : keys) {
      key.algId().writeTo(buffer);
      buffer.putShort((short) key.length()).put(key.bytes());
    }
    return buffer.array();
  }
}
