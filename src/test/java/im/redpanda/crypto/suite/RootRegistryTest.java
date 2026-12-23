package im.redpanda.crypto.suite;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import im.redpanda.crypto.AlgId;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Root profiles and policy limits as registry values. */
class RootRegistryTest {

  private static final List<AlgId> ALGORITHMS = List.of(AlgId.of(0x0201), AlgId.of(0x0210));

  private final SuiteRegistry registry = Protocol24Suites.registry();

  @Test
  void theStandardRootProfiles() {
    RootSignatureSet v1 = registry.rootProfile(1).orElseThrow();
    RootSignatureSet testnet = registry.rootProfile(0x8001).orElseThrow();
    assertThat(v1.name()).isEqualTo("root-v1");
    assertThat(v1.testnet()).isFalse();
    assertThat(testnet.name()).isEqualTo("root-testnet");
    assertThat(testnet.testnet()).isTrue();
    assertThat(v1.algIds()).isEqualTo(ALGORITHMS);
    assertThat(testnet.algIds()).isEqualTo(ALGORITHMS);
    for (int unknown : new int[] {0, -1, 2, 0x7FFF, 0x8000, 0x10001, 0x18001}) {
      assertThat(registry.rootProfile(unknown)).as("profile %d", unknown).isEmpty();
    }
    assertThat(TestSuites.registry().rootProfile(0x8001)).containsSame(testnet);
  }

  @Test
  void profileIdsAreOneToFfffAndTheUpperHalfIsTestnet() {
    var members = registry.rootProfile(1).orElseThrow().members();
    for (int invalid : new int[] {0, -1, 0x10000}) {
      assertThatThrownBy(() -> new RootSignatureSet(invalid, "r", members))
          .isInstanceOf(IllegalArgumentException.class);
    }
    assertThat(new RootSignatureSet(0x7FFF, "r", members).testnet()).isFalse();
    assertThat(new RootSignatureSet(0x8000, "r", members).testnet()).isTrue();
    assertThat(new RootSignatureSet(0xFFFF, "r", members).testnet()).isTrue();
  }

  @Test
  void duplicateProfileIdsAndNamesAreRefused() {
    var members = registry.rootProfile(1).orElseThrow().members();
    var builder = SuiteRegistry.builder().rootProfile(new RootSignatureSet(1, "a", members));
    assertThatThrownBy(() -> builder.rootProfile(new RootSignatureSet(1, "b", members)))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> builder.rootProfile(new RootSignatureSet(2, "a", members)))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void theAlgorithmsOfARootProfileNeedNames() {
    var builder =
        SuiteRegistry.builder()
            .signature(registry.signature())
            .algorithm(AlgId.of(0x0201), "Ed25519 (RFC 8032)")
            .rootProfile(registry.rootProfile(1).orElseThrow());
    assertThatThrownBy(builder::build).isInstanceOf(IllegalStateException.class);
  }

  @Test
  void policyLimits() {
    assertThat(registry.policyLimits()).isEqualTo(new PolicyLimits(40960, 64, 8, 8));
    assertThat(TestSuites.registry().policyLimits()).isEqualTo(registry.policyLimits());
    var without = SuiteRegistry.builder().signature(registry.signature());
    without.algorithm(AlgId.of(0x0201), "Ed25519 (RFC 8032)");
    SuiteRegistry built = without.build();
    assertThatThrownBy(built::policyLimits).isInstanceOf(IllegalStateException.class);
    for (int i = 0; i < 4; i++) {
      int[] values = {1, 1, 1, 1};
      values[i] = 0;
      assertThatThrownBy(() -> new PolicyLimits(values[0], values[1], values[2], values[3]))
          .isInstanceOf(IllegalArgumentException.class);
    }
  }
}
