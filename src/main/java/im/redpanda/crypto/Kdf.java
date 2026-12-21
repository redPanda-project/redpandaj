package im.redpanda.crypto;

/**
 * Port for an extract-and-expand key derivation function and the hash it is built on (the suite's
 * hash, SPEC-crypto-agility §2.2).
 *
 * <p>Implementations are stateless and safe for concurrent use.
 */
public interface Kdf {

  /** The algorithm this port implements. */
  AlgId algId();

  /**
   * Output length of {@link #hash} and of {@link #extract} in bytes; also the natural length of a
   * pseudorandom key for {@link #expand}.
   */
  int hashLength();

  /** The largest {@code length} {@link #expand} can produce. */
  int maxExpandLength();

  /**
   * Extract step: condenses the input key material into a pseudorandom key of {@link #hashLength()}
   * bytes.
   *
   * @param salt optional salt; {@code null} and empty are equivalent and stand for {@link
   *     #hashLength()} zero bytes
   */
  byte[] extract(byte[] salt, byte[] ikm);

  /**
   * Expand step: derives {@code length} bytes from a pseudorandom key.
   *
   * @param prk pseudorandom key, normally the output of {@link #extract}
   * @param info context information; {@code null} and empty are equivalent
   * @throws IllegalArgumentException if {@code length} is negative or exceeds {@link
   *     #maxExpandLength()}
   */
  byte[] expand(byte[] prk, byte[] info, int length);

  /** The underlying hash of {@code data}, {@link #hashLength()} bytes. */
  byte[] hash(byte[] data);
}
