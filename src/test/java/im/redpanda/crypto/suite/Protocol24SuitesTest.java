package im.redpanda.crypto.suite;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import im.redpanda.crypto.AlgId;
import org.junit.jupiter.api.Test;

/** {@link Protocol24Suites} and the registry lookups the key bundle rules use. */
class Protocol24SuitesTest {

  private final SuiteRegistry registry = Protocol24Suites.registry();

  @Test
  void theNamedSetsOfANode() {
    assertThat(registry).isSameAs(Protocol23Suites.registry());
    assertThat(Protocol24Suites.nodeAnchorSet().name()).isEqualTo("anchor-node-v1");
    assertThat(Protocol24Suites.nodeOperationalSet().name()).isEqualTo("S-H");
  }

  @Test
  void lookupsByAlgorithm() {
    SignatureSet anchor = Protocol24Suites.nodeAnchorSet();
    assertThat(registry.anchorSetOf(anchor.algIds())).containsSame(anchor);
    assertThat(registry.anchorSetOf(Protocol24Suites.nodeOperationalSet().algIds())).isEmpty();
    for (AlgId algId : anchor.algIds()) {
      assertThat(registry.verifier(algId))
          .hasValueSatisfying(v -> assertThat(v.algId()).isEqualTo(algId));
    }
    AlgId x25519 = Protocol23Suites.onion().keyAgreement().algId();
    assertThat(registry.onionKeyAgreement(x25519)).isPresent();
    assertThat(registry.verifier(x25519)).isEmpty();
    assertThat(registry.onionKeyAgreement(anchor.algIds().get(0))).isEmpty();
  }

  @Test
  void returnPathLifetime() {
    assertThat(registry.maxReturnPathLifetimeSeconds()).isEqualTo(86400);
    assertThat(TestSuites.registry().maxReturnPathLifetimeSeconds()).isEqualTo(86400);
    SuiteRegistry without =
        SuiteRegistry.builder()
            .signature(registry.signature())
            .algorithm(registry.signature().signer().algId(), "Ed25519 (RFC 8032)")
            .build();
    assertThatThrownBy(without::maxReturnPathLifetimeSeconds)
        .isInstanceOf(IllegalStateException.class);
    assertThatThrownBy(() -> SuiteRegistry.builder().maxReturnPathLifetimeSeconds(0))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void bundleLimits() {
    BundleLimits limits = registry.bundleLimits();
    assertThat(limits.maxSignedBundleBytes()).isEqualTo(57344);
    assertThat(limits.maxLifetimeSeconds()).isEqualTo(2592000);
    assertThat(limits.notAfterToleranceSeconds()).isEqualTo(86400);
    assertThat(limits.renewAfterSeconds()).isEqualTo(1296000);
    assertThat(limits.powNonceLength()).isEqualTo(8);
    assertThat(limits.powLeadingZeroBits()).isEqualTo(8);
    assertThat(limits.maxKemKeys()).isEqualTo(8);
    assertThat(limits.maxSigKeys()).isEqualTo(8);
    assertThat(limits.maxAnchorSigs()).isEqualTo(8);
    assertThat(limits.maxSuites()).isEqualTo(16);
    assertThat(limits.bundleCacheEntries()).isEqualTo(256);
    assertThat(limits.tombstoneEntries()).isEqualTo(65536);
    assertThat(limits.negativeCacheEntries()).isEqualTo(4096);
    assertThat(limits.negativeCacheSeconds()).isEqualTo(600);
    assertThat(TestSuites.registry().bundleLimits()).isEqualTo(registry.bundleLimits());
    SuiteRegistry without =
        SuiteRegistry.builder()
            .signature(registry.signature())
            .algorithm(registry.signature().signer().algId(), "Ed25519 (RFC 8032)")
            .build();
    assertThatThrownBy(without::bundleLimits).isInstanceOf(IllegalStateException.class);
  }

  @Test
  void implausibleBundleLimitsAreRefused() {
    // renewal not below the lifetime
    assertRefused(100, 100, 8, 8, 8);
    // nothing may be zero or negative
    assertRefused(100, 0, 8, 8, 8);
    assertRefused(100, 50, 8, 8, 0);
    assertRefused(100, 50, 8, 8, -1);
    // a proof of work that no search can deliver
    assertRefused(100, 50, 7, 8, 8);
    assertRefused(100, 50, 8, 257, 8);
  }

  private static void assertRefused(
      long lifetime, long renewAfter, int nonceLength, int zeroBits, int maxSuites) {
    assertThatThrownBy(
            () ->
                new BundleLimits(
                    1,
                    lifetime,
                    1,
                    renewAfter,
                    nonceLength,
                    zeroBits,
                    1,
                    1,
                    1,
                    maxSuites,
                    1,
                    1,
                    1,
                    1))
        .isInstanceOf(IllegalArgumentException.class);
  }
}
