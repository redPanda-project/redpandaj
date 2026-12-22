package im.redpanda.crypto.suite;

/**
 * The registry values of identity key bundles (SPEC-crypto-agility §3.2): sizes in bytes, times in
 * seconds. All of them are positive and a bundle is renewed before it expires.
 *
 * @param maxSignedBundleBytes largest {@code SignedKeyBundle}
 * @param maxLifetimeSeconds longest validity of a bundle
 * @param notAfterToleranceSeconds how far {@code not_after} may lie beyond now plus the lifetime
 * @param renewAfterSeconds age from which a node renews its bundle
 * @param powNonceLength exact length of the proof-of-work nonce
 * @param powLeadingZeroBits leading zero bits the proof of work needs
 * @param maxKemKeys most {@code kem_keys} of a bundle
 * @param maxSigKeys most {@code sig_keys} of a bundle
 * @param maxAnchorSigs most entries of {@code anchor_sigs}
 * @param maxSuites most {@code suites} of a bundle
 * @param bundleCacheEntries verified bundles kept
 * @param tombstoneEntries evicted bundles remembered
 * @param negativeCacheEntries failed bundles remembered
 * @param negativeCacheSeconds how long a failed bundle is remembered
 */
public record BundleLimits(
    int maxSignedBundleBytes,
    long maxLifetimeSeconds,
    long notAfterToleranceSeconds,
    long renewAfterSeconds,
    int powNonceLength,
    int powLeadingZeroBits,
    int maxKemKeys,
    int maxSigKeys,
    int maxAnchorSigs,
    int maxSuites,
    int bundleCacheEntries,
    int tombstoneEntries,
    int negativeCacheEntries,
    long negativeCacheSeconds) {

  public BundleLimits {
    positive(maxSignedBundleBytes, "maxSignedBundleBytes");
    positive(maxLifetimeSeconds, "maxLifetimeSeconds");
    positive(notAfterToleranceSeconds, "notAfterToleranceSeconds");
    positive(renewAfterSeconds, "renewAfterSeconds");
    positive(powNonceLength, "powNonceLength");
    positive(powLeadingZeroBits, "powLeadingZeroBits");
    positive(maxKemKeys, "maxKemKeys");
    positive(maxSigKeys, "maxSigKeys");
    positive(maxAnchorSigs, "maxAnchorSigs");
    positive(maxSuites, "maxSuites");
    positive(bundleCacheEntries, "bundleCacheEntries");
    positive(tombstoneEntries, "tombstoneEntries");
    positive(negativeCacheEntries, "negativeCacheEntries");
    positive(negativeCacheSeconds, "negativeCacheSeconds");
    if (renewAfterSeconds >= maxLifetimeSeconds) {
      throw new IllegalArgumentException("renewAfterSeconds must be below maxLifetimeSeconds");
    }
    // the search counts in a u64 and the proof of work is a 32-byte hash
    if (powNonceLength < Long.BYTES || powLeadingZeroBits > 256) {
      throw new IllegalArgumentException("proof of work limits cannot be met");
    }
  }

  private static void positive(long value, String name) {
    if (value <= 0) {
      throw new IllegalArgumentException(name + " must be positive: " + value);
    }
  }
}
