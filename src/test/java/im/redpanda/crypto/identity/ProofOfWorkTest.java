package im.redpanda.crypto.identity;

import static im.redpanda.crypto.identity.TestIdentity.ANCHOR;
import static im.redpanda.crypto.identity.TestIdentity.REGISTRY;
import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.crypto.suite.BundleLimits;
import im.redpanda.crypto.suite.SuiteRegistry;
import java.util.HexFormat;
import org.junit.jupiter.api.Test;

class ProofOfWorkTest {

  /** First counter with a zero first byte of SHA-256d, computed with Python hashlib. */
  private static final byte[] NONCE = HexFormat.of().parseHex("0000000000000182");

  @Test
  void theSearchFindsTheFirstNonce() {
    assertThat(ProofOfWork.search(REGISTRY, ANCHOR.fingerprint())).isEqualTo(NONCE);
    assertThat(ProofOfWork.satisfies(REGISTRY, ANCHOR.fingerprint(), NONCE)).isTrue();
  }

  @Test
  void theZeroBitsAreCountedFromTheMostSignificantBitOfEachByte() {
    // with twelve bits, computed with Python hashlib: the hashes start 00 07 and 00 30
    SuiteRegistry twelve = withZeroBits(12);

    assertThat(ProofOfWork.satisfies(twelve, ANCHOR.fingerprint(), nonce("000000000000080b")))
        .isTrue();
    // starts 00 0f: exactly twelve zero bits
    assertThat(ProofOfWork.satisfies(twelve, ANCHOR.fingerprint(), nonce("00000000000009f3")))
        .isTrue();
    assertThat(ProofOfWork.satisfies(twelve, ANCHOR.fingerprint(), nonce("00000000000005c8")))
        .isFalse();
  }

  private static byte[] nonce(String hex) {
    return HexFormat.of().parseHex(hex);
  }

  private static SuiteRegistry withZeroBits(int zeroBits) {
    BundleLimits l = REGISTRY.bundleLimits();
    return SuiteRegistry.builder()
        .from(REGISTRY)
        .bundleLimits(
            new BundleLimits(
                l.maxSignedBundleBytes(),
                l.maxLifetimeSeconds(),
                l.notAfterToleranceSeconds(),
                l.renewAfterSeconds(),
                l.powNonceLength(),
                zeroBits,
                l.maxKemKeys(),
                l.maxSigKeys(),
                l.maxAnchorSigs(),
                l.maxSuites(),
                l.bundleCacheEntries(),
                l.tombstoneEntries(),
                l.negativeCacheEntries(),
                l.negativeCacheSeconds()))
        .build();
  }

  @Test
  void anotherNonceOrAWrongLengthDoesNot() {
    byte[] before = NONCE.clone();
    before[7]--;

    assertThat(ProofOfWork.satisfies(REGISTRY, ANCHOR.fingerprint(), before)).isFalse();
    assertThat(ProofOfWork.satisfies(REGISTRY, ANCHOR.fingerprint(), new byte[7])).isFalse();
    assertThat(ProofOfWork.satisfies(REGISTRY, ANCHOR.fingerprint(), new byte[9])).isFalse();
  }
}
