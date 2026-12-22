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
  void bundleLimits() {
    assertThat(registry.bundleLimits())
        .isEqualTo(
            new BundleLimits(
                57344, 2592000, 86400, 1296000, 8, 8, 8, 8, 16, 256, 65536, 4096, 600));
    assertThat(TestSuites.registry().bundleLimits()).isEqualTo(registry.bundleLimits());
    SuiteRegistry without =
        SuiteRegistry.builder()
            .signature(registry.signature())
            .algorithm(registry.signature().signer().algId(), "Ed25519 (RFC 8032)")
            .build();
    assertThatThrownBy(without::bundleLimits).isInstanceOf(IllegalStateException.class);
  }
}
