package im.redpanda.crypto.policy;

import static im.redpanda.crypto.policy.TestPolicies.ED25519;
import static im.redpanda.crypto.policy.TestPolicies.E_C1;
import static im.redpanda.crypto.policy.TestPolicies.L_H1;
import static im.redpanda.crypto.policy.TestPolicies.L_H2;
import static im.redpanda.crypto.policy.TestPolicies.L_P23;
import static im.redpanda.crypto.policy.TestPolicies.ML_DSA;
import static im.redpanda.crypto.policy.TestPolicies.O_C1;
import static im.redpanda.crypto.policy.TestPolicies.O_C2;
import static im.redpanda.crypto.policy.TestPolicies.SLH_DSA;
import static im.redpanda.crypto.policy.TestPolicies.rule;
import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.Layer;
import im.redpanda.crypto.SuiteId;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;

/** What a policy allows, and the suite selection on top of it. */
class PolicyViewTest {

  private final TestPolicies testnet = new TestPolicies(TestRoots.TESTNET);
  private final TestPolicies production = new TestPolicies(TestRoots.PRODUCTION);

  private static AppliedPolicy view(
      TestPolicies policies, List<SuiteRule> rules, List<List<AlgId>> sets) {
    TrustedRoot root = policies.trusted(1, policies.signed(policies.bytes(1, 0, rules, sets)));
    return new PolicyService(TestPolicies.SUITES, root, new MemoryPolicyStore()).current();
  }

  private static AppliedPolicy view(TestPolicies policies, SuiteRule... rules) {
    return view(policies, List.of(rules), TestPolicies.SIG_SETS);
  }

  @Test
  void onlyShippedSuitesWithARuleAreUsableAndNeverTheProtocol23Link() {
    SuiteId unknown = SuiteId.of(0x0199);
    AppliedPolicy view =
        view(
            testnet,
            rule(L_P23, SuiteState.PREFERRED),
            rule(unknown, SuiteState.PREFERRED),
            rule(L_H1, SuiteState.ACTIVE));

    for (SuiteId forbidden : List.of(L_P23, unknown, L_H2, O_C1)) {
      assertThat(view.stateOf(forbidden)).isEqualTo(SuiteState.FORBIDDEN);
      assertThat(view.accepts(forbidden)).isFalse();
    }
    assertThat(view.preferenceOrder(Layer.LINK)).containsExactly(L_H1);
    assertThat(view.acceptanceOrder(Layer.LINK)).containsExactly(L_H1);
  }

  @Test
  void theOrdersGoByStateAndThenByRule() {
    List<SuiteRule> rules =
        List.of(
            rule(L_H1, SuiteState.SUNSET),
            rule(L_H2, SuiteState.ACTIVE),
            rule(O_C2, SuiteState.ACTIVE),
            rule(O_C1, SuiteState.PREFERRED),
            rule(E_C1, SuiteState.FORBIDDEN));
    AppliedPolicy view = view(production, rules, TestPolicies.SIG_SETS);

    assertThat(view.preferenceOrder(Layer.ONION)).containsExactly(O_C1, O_C2);
    assertThat(view.preferenceOrder(Layer.LINK)).containsExactly(L_H2);
    assertThat(view.acceptanceOrder(Layer.LINK)).containsExactly(L_H2, L_H1);
    assertThat(view.accepts(L_H1)).isTrue();
    assertThat(view.accepts(E_C1)).isFalse();
    assertThat(view.preferenceOrder(Layer.E2E)).isEmpty();
    assertThat(view.acceptanceOrder(Layer.E2E)).isEmpty();
    assertThat(view.unusableLayers()).containsExactly(Layer.E2E);
    assertThat(view.epoch()).isEqualTo(1);
  }

  @Test
  void experimentalSuitesCountUnderATestnetRootOnly() {
    SuiteRule[] rules = {rule(L_H1, SuiteState.EXPERIMENTAL), rule(L_H2, SuiteState.ACTIVE)};
    AppliedPolicy onTestnet = view(testnet, rules);
    AppliedPolicy onProduction = view(production, rules);

    assertThat(onTestnet.testnetRoot()).isTrue();
    assertThat(onTestnet.preferenceOrder(Layer.LINK)).containsExactly(L_H2, L_H1);
    assertThat(onTestnet.acceptanceOrder(Layer.LINK)).containsExactly(L_H2, L_H1);
    assertThat(onTestnet.accepts(L_H1)).isTrue();

    assertThat(onProduction.testnetRoot()).isFalse();
    assertThat(SuiteSelector.offer(onProduction, Layer.LINK)).containsExactly(L_H2);
    assertThat(onProduction.acceptanceOrder(Layer.LINK)).containsExactly(L_H2);
    assertThat(onProduction.accepts(L_H1)).isFalse();
    assertThat(SuiteSelector.select(List.of(L_H1), onProduction, Layer.LINK)).isEmpty();
  }

  @Test
  void aLayerWithoutAPreferredOrActiveSuiteNeedsAnUpdate() {
    AppliedPolicy view =
        view(
            testnet,
            rule(L_H1, SuiteState.EXPERIMENTAL),
            rule(O_C1, SuiteState.SUNSET),
            rule(E_C1, SuiteState.ACTIVE));
    assertThat(view.unusableLayers()).containsExactly(Layer.LINK, Layer.ONION);
    assertThat(view(testnet, TestPolicies.baselineRules(), TestPolicies.SIG_SETS).unusableLayers())
        .isEmpty();
  }

  @Test
  void aSignatureSetCoversOneEntryAndStaysInsideTheirUnion() {
    AppliedPolicy view =
        view(
            testnet,
            TestPolicies.baselineRules(),
            List.of(List.of(ED25519, ML_DSA), List.of(SLH_DSA)));
    assertThat(view.acceptsSigSet(List.of(ED25519, ML_DSA))).isTrue();
    assertThat(view.acceptsSigSet(List.of(SLH_DSA))).isTrue();
    assertThat(view.acceptsSigSet(List.of(ED25519, ML_DSA, SLH_DSA))).isTrue();
    assertThat(view.acceptsSigSet(List.of(ED25519, SLH_DSA))).isTrue();
    assertThat(view.acceptsSigSet(List.of(ED25519))).isFalse();
    assertThat(view.acceptsSigSet(List.of(ED25519, ML_DSA, AlgId.of(0x0777)))).isFalse();
    assertThat(view.acceptsSigSet(List.of())).isFalse();
  }

  @Test
  void theAcceptingSideSelectsInItsOwnOrder() {
    AppliedPolicy view =
        view(
            testnet,
            rule(L_H1, SuiteState.SUNSET),
            rule(L_H2, SuiteState.ACTIVE),
            rule(O_C1, SuiteState.ACTIVE));
    SuiteId unknown = SuiteId.of(0x0199);

    assertThat(SuiteSelector.offer(view, Layer.LINK)).containsExactly(L_H2);
    assertThat(SuiteSelector.select(List.of(unknown, L_H1, L_H1, L_H2), view, Layer.LINK))
        .contains(L_H2);
    assertThat(SuiteSelector.select(List.of(L_H1), view, Layer.LINK)).contains(L_H1);
    assertThat(SuiteSelector.select(List.of(unknown, L_P23, O_C1), view, Layer.LINK)).isEmpty();
    assertThat(SuiteSelector.select(List.of(), view, Layer.LINK)).isEmpty();
    assertThat(SuiteSelector.stillAcceptable(L_H1, view, Layer.LINK)).isTrue();
    assertThat(SuiteSelector.stillAcceptable(L_P23, view, Layer.LINK)).isFalse();
    // usable in its own layer is not usable in another one
    assertThat(view.accepts(O_C1)).isTrue();
    assertThat(SuiteSelector.stillAcceptable(O_C1, view, Layer.ONION)).isTrue();
    assertThat(SuiteSelector.stillAcceptable(O_C1, view, Layer.LINK)).isFalse();
  }

  @Test
  void aSuiteIsAnsweredForLikeItsId() {
    AppliedPolicy view =
        view(testnet, rule(O_C1, SuiteState.ACTIVE), rule(O_C2, SuiteState.FORBIDDEN));

    assertThat(view.accepts(TestPolicies.SUITES.onion(O_C1).orElseThrow())).isTrue();
    assertThat(view.accepts(TestPolicies.SUITES.onion(O_C2).orElseThrow())).isFalse();
    // no rule at all
    assertThat(view.accepts(TestPolicies.SUITES.link(L_H1).orElseThrow())).isFalse();
  }

  @Test
  void theViewOfASignedPolicyNeedsTheRootOfThePublicKeys() {
    byte[] signed = testnet.signed(3);

    assertThat(viewOf(TestRoots.TESTNET, signed))
        .hasValueSatisfying(
            view -> {
              assertThat(view.epoch()).isEqualTo(3);
              assertThat(view.testnetRoot()).isTrue();
            });
    assertThat(viewOf(TestRoots.PRODUCTION, signed)).isEmpty();
    byte[] policy = testnet.bytes(3, 0, TestPolicies.baselineRules(), TestPolicies.SIG_SETS);
    assertThat(viewOf(TestRoots.TESTNET, testnet.withBadSignature(policy, SLH_DSA))).isEmpty();
    assertThat(viewOf(TestRoots.TESTNET, new byte[] {1, 2, 3})).isEmpty();
  }

  private Optional<AppliedPolicy> viewOf(TestRoots.TestRoot root, byte[] signed) {
    return PolicySigning.view(
        testnet.counting.registry,
        new PolicySigning.PublicRoot(root.profileId(), root.encodedPublicKeys()),
        signed);
  }
}
