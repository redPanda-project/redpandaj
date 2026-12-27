package im.redpanda.crypto.policy;

import static im.redpanda.crypto.policy.TestPolicies.L_H1;
import static im.redpanda.crypto.policy.TestPolicies.L_H2;
import static im.redpanda.crypto.policy.TestPolicies.L_P23;
import static im.redpanda.crypto.policy.TestPolicies.rule;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.Layer;
import im.redpanda.crypto.SuiteId;
import java.security.GeneralSecurityException;
import java.util.List;
import org.junit.jupiter.api.Test;

class LinkNegotiatorTest {

  private static final int P23 = 0x0100;
  private static final int H1 = 0x0111;
  private static final int H2 = 0x0112;
  private static final int UNKNOWN = 0x0199;

  private final TestPolicies policies = new TestPolicies(TestRoots.PRODUCTION);

  private PolicyView view(SuiteRule... rules) {
    TrustedRoot root =
        policies.trusted(
            1, policies.signed(policies.bytes(1, 0, List.of(rules), TestPolicies.SIG_SETS)));
    return new PolicyService(TestPolicies.SUITES, root, new MemoryPolicyStore()).current();
  }

  private LinkNegotiator negotiator(PolicyView view) {
    return new LinkNegotiator(TestPolicies.SUITES, view);
  }

  @Test
  void theOfferAndTheAcceptanceFollowTheStates() {
    LinkNegotiator negotiator =
        negotiator(view(rule(L_H1, SuiteState.SUNSET), rule(L_H2, SuiteState.ACTIVE)));

    assertThat(negotiator.offer()).containsExactly(H2);
    assertThat(negotiator.acceptance()).containsExactly(H2, H1);
    assertThat(negotiator.preferred().orElseThrow().tag()).containsExactly(0x01, 0x12);
    assertThat(negotiator.names(negotiator.preferred().orElseThrow(), 0x0112)).isTrue();
    assertThat(negotiator.names(negotiator.preferred().orElseThrow(), 0x0111)).isFalse();
  }

  @Test
  void theProtocol23LinkIsNeverNegotiated() throws GeneralSecurityException {
    LinkNegotiator negotiator =
        negotiator(view(rule(L_P23, SuiteState.PREFERRED), rule(L_H1, SuiteState.ACTIVE)));

    assertThat(negotiator.offer()).containsExactly(H1);
    assertThat(negotiator.acceptance()).containsExactly(H1);
    assertThat(negotiator.select(List.of(P23))).isEmpty();
  }

  /** A real policy never lists a row without a KEM; the negotiator does not rely on that. */
  @Test
  void aViewThatListsTheProtocol23LinkFirstIsNotFollowed() throws GeneralSecurityException {
    PolicyView real = view(rule(L_H1, SuiteState.PREFERRED));
    PolicyView listsIt =
        new PolicyView() {
          @Override
          public SuiteState stateOf(SuiteId suite) {
            return real.stateOf(suite);
          }

          @Override
          public List<SuiteId> preferenceOrder(Layer layer) {
            return List.of(L_P23, L_H1);
          }

          @Override
          public List<SuiteId> acceptanceOrder(Layer layer) {
            return List.of(L_P23, L_H1);
          }

          @Override
          public boolean accepts(SuiteId suite) {
            return acceptanceOrder(Layer.LINK).contains(suite);
          }

          @Override
          public boolean acceptsSigSet(List<AlgId> algIds) {
            return real.acceptsSigSet(algIds);
          }

          @Override
          public List<Layer> unusableLayers() {
            return real.unusableLayers();
          }

          @Override
          public long epoch() {
            return real.epoch();
          }

          @Override
          public boolean testnetRoot() {
            return real.testnetRoot();
          }
        };
    LinkNegotiator negotiator = negotiator(listsIt);

    assertThat(negotiator.offer()).containsExactly(H1);
    assertThat(negotiator.preferred().orElseThrow().suite().id()).isEqualTo(L_H1);
    assertThat(negotiator.select(List.of(P23, H1)).orElseThrow().suite().id()).isEqualTo(L_H1);
  }

  @Test
  void theOwnOrderDecidesAndUnknownIdsAreSkipped() throws GeneralSecurityException {
    LinkNegotiator negotiator =
        negotiator(view(rule(L_H1, SuiteState.PREFERRED), rule(L_H2, SuiteState.ACTIVE)));

    NegotiatedSuite selected = negotiator.select(List.of(UNKNOWN, 0xFFFF, H2, H1)).orElseThrow();

    assertThat(selected.tag()).containsExactly(0x01, 0x11);
    assertThat(selected.suite().id()).isEqualTo(L_H1);
    assertThat(selected.suite().usesKem()).isTrue();
    selected.tag()[0] = 0;
    assertThat(selected.tag()).containsExactly(0x01, 0x11);
    assertThat(negotiator.select(List.of(UNKNOWN))).isEmpty();
    assertThat(negotiator.select(List.of())).isEmpty();
  }

  @Test
  void duplicatesAndNumbersAbove16BitsAreRejected() {
    LinkNegotiator negotiator = negotiator(view(rule(L_H1, SuiteState.PREFERRED)));

    for (List<Integer> offer :
        List.of(
            List.of(H1, H1), List.of(UNKNOWN, H1, UNKNOWN), List.of(H1, 0x1_0000), List.of(-1))) {
      assertThatThrownBy(() -> negotiator.select(offer))
          .isInstanceOf(GeneralSecurityException.class);
    }
  }

  @Test
  void theSelectionIsCheckedAgainAgainstThePolicyInForce() throws GeneralSecurityException {
    PolicyView before = view(rule(L_H1, SuiteState.PREFERRED), rule(L_H2, SuiteState.ACTIVE));
    LinkNegotiator negotiator = negotiator(before);
    NegotiatedSuite selected = negotiator.select(List.of(H1)).orElseThrow();

    assertThat(negotiator.stillAcceptable(selected, before)).isTrue();
    assertThat(negotiator.stillAcceptable(selected, view(rule(L_H1, SuiteState.SUNSET)))).isTrue();
    assertThat(
            negotiator.stillAcceptable(
                selected, view(rule(L_H1, SuiteState.FORBIDDEN), rule(L_H2, SuiteState.PREFERRED))))
        .isFalse();
  }

  @Test
  void aPolicyWithoutAUsableLinkSuiteOffersNothing() throws GeneralSecurityException {
    LinkNegotiator negotiator = negotiator(view(rule(L_H1, SuiteState.FORBIDDEN)));

    assertThat(negotiator.offer()).isEmpty();
    assertThat(negotiator.preferred()).isEmpty();
    assertThat(negotiator.select(List.of(H1, H2))).isEmpty();
  }
}
