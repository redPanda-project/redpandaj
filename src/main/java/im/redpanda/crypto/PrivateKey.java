package im.redpanda.crypto;

import java.util.Objects;

/**
 * Opaque private key handle: the algorithm it belongs to plus its encoding. Immutable; the bytes
 * are copied on the way in and out. {@link #toString()} never shows key material.
 *
 * <p>As with {@link PublicKey}, the constructor does not validate the encoding; handles come from a
 * port ({@code generateKeyPair()}, {@code deriveKeyPair(...)}, {@code keyPairFromPrivate(...)}).
 */
public final class PrivateKey {

  private final AlgId algId;
  // transient: a reflective serialiser (Gson) must never write key material out, whatever object
  // holds this handle; the class is not Serializable, so this has no other effect.
  private final transient byte[] bytes;

  public PrivateKey(AlgId algId, byte[] bytes) {
    this.algId = Objects.requireNonNull(algId, "algId");
    this.bytes = Objects.requireNonNull(bytes, "bytes").clone();
  }

  public AlgId algId() {
    return algId;
  }

  /** A copy of the encoded key. The caller owns the copy and should not keep it around. */
  public byte[] bytes() {
    return bytes.clone();
  }

  /** Length of the encoded key in bytes. */
  public int length() {
    return bytes.length;
  }

  /** Same algorithm and same bytes; the byte comparison does not exit early. */
  @Override
  public boolean equals(Object obj) {
    if (!(obj instanceof PrivateKey other)
        || !algId.equals(other.algId)
        || bytes.length != other.bytes.length) {
      return false;
    }
    int difference = 0;
    for (int i = 0; i < bytes.length; i++) {
      difference |= bytes[i] ^ other.bytes[i];
    }
    return difference == 0;
  }

  /** Derived from the public parts only (algorithm and length), never from key material. */
  @Override
  public int hashCode() {
    return 31 * algId.hashCode() + bytes.length;
  }

  @Override
  public String toString() {
    return "PrivateKey[" + algId + ", " + bytes.length + " bytes]";
  }
}
