package im.redpanda.crypto;

/**
 * Port for a fixed-length cryptographic hash used on its own, outside a suite: the fixed-purpose
 * algorithms of SPEC-crypto-agility §8.2 (fingerprints, proof of work, negative cache, update
 * digest). A suite's hash is part of its {@link Kdf}, not a {@code Digest}.
 *
 * <p>Implementations are stateless and safe for concurrent use.
 */
public interface Digest {

  /** The algorithm this port implements. */
  AlgId algId();

  /** Output length of {@link #hash} in bytes. */
  int length();

  /**
   * The hash of {@code data}: a new array of {@link #length()} bytes. {@code data} is read, never
   * kept or changed.
   */
  byte[] hash(byte[] data);
}
