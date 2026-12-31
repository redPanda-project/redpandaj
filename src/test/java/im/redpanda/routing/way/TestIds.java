package im.redpanda.routing.way;

import im.redpanda.identity.KademliaId;

final class TestIds {
  private TestIds() {}

  /** An id that is zero apart from its first and last byte: {@code id(n)} is at distance n. */
  static KademliaId id(int first) {
    return id(first, 0);
  }

  static KademliaId id(int first, int last) {
    byte[] bytes = new byte[KademliaId.ID_LENGTH_BYTES];
    bytes[0] = (byte) first;
    bytes[bytes.length - 1] = (byte) last;
    return new KademliaId(bytes);
  }
}
