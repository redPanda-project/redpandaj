package im.redpanda.crypto.suite;

/**
 * The registry values of identity key bundles (SPEC-crypto-agility §3.2): sizes in bytes, times in
 * seconds.
 *
 * @param maxSignedBundleBytes largest {@code SignedKeyBundle}
 * @param maxLifetimeSeconds longest validity of a bundle
 * @param notAfterToleranceSeconds how far {@code not_after} may lie beyond now plus the lifetime
 * @param renewAfterSeconds age from which a node renews its bundle
 * @param powNonceLength exact length of the proof-of-work nonce
 * @param powLeadingZeroBits leading zero bits the proof of work needs
 * @param maxKemKeys most {@code kem_keys} of a bundle
 * @param maxSigKeys most {@code sig_keys} of a bundle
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
    int maxSuites,
    int bundleCacheEntries,
    int tombstoneEntries,
    int negativeCacheEntries,
    long negativeCacheSeconds) {}
