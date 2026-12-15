package im.redpanda.crypto;

import java.util.Arrays;
import java.util.HexFormat;
import java.util.Objects;

/**
 * Opaque public key handle: the algorithm it belongs to plus its encoding. Immutable; the bytes are
 * copied on the way in and out.
 *
 * <p>The constructor does not validate the encoding — it cannot, it knows no algorithm. Protocol
 * code obtains handles from a port ({@code publicKey(bytes)}, {@code generateKeyPair()}, ...),
 * which checks length and encoding.
 */
public final class PublicKey {

  private final AlgId algId;
  private final byte[] bytes;

  public PublicKey(AlgId algId, byte[] bytes) {
    this.algId = Objects.requireNonNull(algId, "algId");
    this.bytes = Objects.requireNonNull(bytes, "bytes").clone();
  }

  public AlgId algId() {
    return algId;
  }

  /** A copy of the encoded key. */
  public byte[] bytes() {
    return bytes.clone();
  }

  /** Length of the encoded key in bytes. */
  public int length() {
    return bytes.length;
  }

  @Override
  public boolean equals(Object obj) {
    return obj instanceof PublicKey other
        && algId.equals(other.algId)
        && Arrays.equals(bytes, other.bytes);
  }

  @Override
  public int hashCode() {
    return 31 * algId.hashCode() + Arrays.hashCode(bytes);
  }

  @Override
  public String toString() {
    return "PublicKey[" + algId + ", " + HexFormat.of().formatHex(bytes) + "]";
  }
}
