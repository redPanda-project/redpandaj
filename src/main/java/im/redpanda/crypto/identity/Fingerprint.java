package im.redpanda.crypto.identity;

import java.util.Arrays;
import java.util.HexFormat;
import java.util.Objects;

/** The 32-byte identity of an anchor; every trust comparison uses all of it. Immutable. */
public final class Fingerprint {

  public static final int LENGTH = 32;

  private final byte[] bytes;

  /**
   * @throws IllegalArgumentException if the array is not {@value #LENGTH} bytes long
   */
  public Fingerprint(byte[] bytes) {
    Objects.requireNonNull(bytes, "bytes");
    if (bytes.length != LENGTH) {
      throw new IllegalArgumentException("a fingerprint has " + LENGTH + " bytes: " + bytes.length);
    }
    this.bytes = bytes.clone();
  }

  /** A copy. */
  public byte[] bytes() {
    return bytes.clone();
  }

  @Override
  public boolean equals(Object obj) {
    return obj instanceof Fingerprint other && Arrays.equals(bytes, other.bytes);
  }

  @Override
  public int hashCode() {
    return Arrays.hashCode(bytes);
  }

  /** The first 8 bytes in hex, for logs. */
  @Override
  public String toString() {
    return HexFormat.of().formatHex(bytes, 0, 8);
  }
}
