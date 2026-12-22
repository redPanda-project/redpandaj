package im.redpanda.crypto.policy;

import static im.redpanda.crypto.policy.TestPolicies.ED25519;
import static im.redpanda.crypto.policy.TestPolicies.L_H1;
import static im.redpanda.crypto.policy.TestPolicies.L_H2;
import static im.redpanda.crypto.policy.TestPolicies.SLH_DSA;
import static im.redpanda.crypto.policy.TestPolicies.SUITES;
import static im.redpanda.crypto.policy.TestPolicies.rule;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import im.redpanda.crypto.Layer;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/** The receiver rules of the policy over start, updates and a failing store. */
class PolicyServiceTest {

  private final TestPolicies policies = new TestPolicies(TestRoots.TESTNET);
  private final MemoryPolicyStore store = new MemoryPolicyStore();

  private PolicyService start(long baselineEpoch) {
    return policies.service(baselineEpoch, store);
  }

  private PolicyService start(long floor, long baselineEpoch) {
    return new PolicyService(
        SUITES, policies.trusted(floor, policies.signed(baselineEpoch)), store);
  }

  @Test
  void withoutAStoredPolicyTheBaselineApplies() {
    PolicyService service = start(2);
    assertThat(service.epoch()).isEqualTo(2);
    assertThat(service.storedPolicy()).isEqualTo(StoredPolicy.NONE);
    assertThat(service.storedRejection()).isEmpty();
    assertThat(service.equivocation()).isEmpty();
    assertThat(service.testnetRoot()).isTrue();
    assertThat(service.preferenceOrder(Layer.LINK)).containsExactly(L_H1, L_H2);
    assertThat(service.unusableLayers()).isEmpty();
    assertThat(store.saves).isEmpty();
  }

  @Test
  void aNewerPolicyIsStoredBeforeItTakesEffect() {
    PolicyService service = start(1);
    AppliedPolicy before = service.current();
    List<Long> whileSaving = new ArrayList<>();
    store.duringSave = () -> whileSaving.add(service.epoch());
    byte[] next =
        policies.signed(
            3, List.of(rule(L_H2, SuiteState.PREFERRED), rule(L_H1, SuiteState.SUNSET)));
    byte[] handedIn = next.clone();

    assertThat(service.accept(handedIn)).isEqualTo(PolicyDecision.APPLIED);
    handedIn[0] = 0;

    assertThat(whileSaving).containsExactly(1L);
    assertThat(store.content).containsExactly(next);
    assertThat(service.signedPolicy()).containsExactly(next);
    assertThat(service.epoch()).isEqualTo(3);
    assertThat(service.storedPolicy()).isEqualTo(StoredPolicy.IN_USE);
    assertThat(service.stateOf(L_H1)).isEqualTo(SuiteState.SUNSET);
    assertThat(service.preferenceOrder(Layer.LINK)).containsExactly(L_H2);
    assertThat(service.accepts(L_H1)).isTrue();
    assertThat(service.unusableLayers()).containsExactly(Layer.ONION, Layer.E2E);
    // a view taken before stays what it was
    assertThat(before.epoch()).isEqualTo(1);
    assertThat(before.stateOf(L_H1)).isEqualTo(SuiteState.PREFERRED);
  }

  @Test
  void theSameOrAnOlderPolicyChangesNothing() {
    PolicyService service = start(1);
    byte[] two = policies.signed(2);
    byte[] three = policies.signed(3);
    service.accept(two);
    service.accept(three);

    assertThat(service.accept(three)).isEqualTo(PolicyDecision.SAME);
    assertThat(service.accept(two)).isEqualTo(PolicyDecision.LOWER_EPOCH);
    assertThat(service.epoch()).isEqualTo(3);
    assertThat(store.saves).containsExactly(two, three);
  }

  @Test
  void anotherPolicyOfTheEffectiveEpochIsReportedAndCheckedInFullOnce() {
    PolicyService service = start(1);
    byte[] five = policies.signed(5);
    service.accept(five);
    byte[] other = policies.bytes(5, 1, TestPolicies.baselineRules(), TestPolicies.SIG_SETS);
    var verified = policies.counting.verified;

    // without the cheap key the full check is not spent
    verified.clear();
    assertThat(service.accept(policies.withBadSignature(other, ED25519)))
        .isEqualTo(PolicyDecision.BAD_SIGNATURE);
    assertThat(verified).containsExactly(ED25519);
    assertThat(service.equivocation()).isEmpty();

    verified.clear();
    assertThat(service.accept(policies.signed(other))).isEqualTo(PolicyDecision.EQUIVOCATION);
    assertThat(verified).containsExactly(ED25519, ED25519, SLH_DSA);
    assertThat(service.equivocation()).contains(new Equivocation(5));

    verified.clear();
    assertThat(service.accept(policies.signed(5, 2))).isEqualTo(PolicyDecision.EQUIVOCATION);
    assertThat(verified).containsExactly(ED25519);

    assertThat(service.signedPolicy()).containsExactly(five);
    assertThat(store.saves).containsExactly(five);
    // the next epoch ends it, the finding stays
    assertThat(service.accept(policies.signed(6))).isEqualTo(PolicyDecision.APPLIED);
    assertThat(service.equivocation()).contains(new Equivocation(5));
  }

  @Test
  void aFailedFullCheckIsSpentUntilTheNextEpoch() {
    PolicyService service = start(5);
    byte[] other = policies.bytes(5, 1, TestPolicies.baselineRules(), TestPolicies.SIG_SETS);
    var verified = policies.counting.verified;
    byte[] halfSigned = policies.withBadSignature(other, SLH_DSA);

    verified.clear();
    assertThat(service.accept(halfSigned)).isEqualTo(PolicyDecision.BAD_SIGNATURE);
    assertThat(verified).containsExactly(ED25519, ED25519, SLH_DSA);

    for (byte[] again : List.of(halfSigned, policies.signed(other))) {
      verified.clear();
      assertThat(service.accept(again)).isEqualTo(PolicyDecision.EQUIVOCATION_UNCHECKED);
      assertThat(verified).containsExactly(ED25519);
    }
    assertThat(service.equivocation()).isEmpty();

    service.accept(policies.signed(6));
    verified.clear();
    assertThat(service.accept(policies.signed(6, 1))).isEqualTo(PolicyDecision.EQUIVOCATION);
    assertThat(verified).containsExactly(ED25519, ED25519, SLH_DSA);
    assertThat(service.equivocation()).contains(new Equivocation(6));
  }

  @Test
  void aRestartBetweenStoringAndApplyingEndsAtTheStoredPolicy() {
    store.content = policies.signed(6);
    PolicyService service = start(2);
    assertThat(service.epoch()).isEqualTo(6);
    assertThat(service.signedPolicy()).containsExactly(store.content);
    assertThat(service.storedPolicy()).isEqualTo(StoredPolicy.IN_USE);
  }

  @Test
  void anOldBackupIsCaughtUpByTheNewerPolicy() {
    store.content = policies.signed(5);
    PolicyService service = start(1);
    assertThat(service.epoch()).isEqualTo(5);
    assertThat(service.accept(policies.signed(8))).isEqualTo(PolicyDecision.APPLIED);
    assertThat(start(1).epoch()).isEqualTo(8);
  }

  @Test
  void aNewBuildIgnoresWhatItsBaselineOrFloorHasOvertaken() {
    byte[] three = policies.signed(3);
    store.content = three.clone();

    PolicyService newerBaseline = start(4);
    assertThat(newerBaseline.epoch()).isEqualTo(4);
    assertThat(newerBaseline.storedPolicy()).isEqualTo(StoredPolicy.OUTDATED);

    PolicyService higherFloor = start(4, 4);
    assertThat(higherFloor.epoch()).isEqualTo(4);
    assertThat(higherFloor.storedPolicy()).isEqualTo(StoredPolicy.REJECTED);
    assertThat(higherFloor.storedRejection()).contains(PolicyDecision.BELOW_FLOOR);

    assertThat(store.content).containsExactly(three);
    assertThat(store.saves).isEmpty();
  }

  @Test
  void goingBackToAnOlderBuildAndForwardKeepsTheStoredPolicy() {
    start(4).accept(policies.signed(6));
    byte[] six = store.content.clone();

    assertThat(start(2).epoch()).isEqualTo(6);
    assertThat(start(4).epoch()).isEqualTo(6);
    assertThat(store.content).containsExactly(six);
    assertThat(store.saves).hasSize(1);
  }

  @Test
  void aStoredPolicyThatThisBuildDoesNotAcceptIsLeftAlone() {
    TestPolicies production = new TestPolicies(TestRoots.PRODUCTION);
    byte[] unsigned = policies.bytes(9, 0, TestPolicies.baselineRules(), TestPolicies.SIG_SETS);
    List<byte[]> contents =
        List.of(
            production.signed(9),
            new byte[] {-1, -1},
            policies.withBadSignature(unsigned, SLH_DSA));
    List<PolicyDecision> reasons =
        List.of(PolicyDecision.WRONG_ROOT, PolicyDecision.MALFORMED, PolicyDecision.BAD_SIGNATURE);
    for (int i = 0; i < contents.size(); i++) {
      store.content = contents.get(i).clone();
      PolicyService service = start(2);
      assertThat(service.epoch()).isEqualTo(2);
      assertThat(service.storedPolicy()).isEqualTo(StoredPolicy.REJECTED);
      assertThat(service.storedRejection()).contains(reasons.get(i));
      assertThat(store.content).containsExactly(contents.get(i));
    }
    assertThat(store.saves).isEmpty();
  }

  @Test
  void ofTwoPoliciesOfOneEpochAtStartTheStoredOneIsKept() {
    byte[] stored = policies.signed(2, 1);
    store.content = stored.clone();
    PolicyService service = start(2);
    assertThat(service.signedPolicy()).containsExactly(stored);
    assertThat(service.equivocation()).contains(new Equivocation(2));
    var verified = policies.counting.verified;
    verified.clear();
    assertThat(service.accept(policies.signed(2))).isEqualTo(PolicyDecision.EQUIVOCATION);
    assertThat(verified).containsExactly(ED25519);
  }

  @Test
  void aStoredBaselineIsNoEquivocation() {
    store.content = policies.signed(2);
    PolicyService service = start(2);
    assertThat(service.storedPolicy()).isEqualTo(StoredPolicy.IN_USE);
    assertThat(service.equivocation()).isEmpty();
  }

  @Test
  void aBaselineThatIsNotAcceptableStopsTheStart() {
    TestPolicies production = new TestPolicies(TestRoots.PRODUCTION);
    assertThatThrownBy(
            () -> new PolicyService(SUITES, policies.trusted(1, production.signed(1)), store))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("WRONG_ROOT");
    assertThatThrownBy(() -> start(3, 2))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("BELOW_FLOOR");
  }

  @Test
  void anUnreadableStoreIsReadAgainBeforeAnythingIsWritten() {
    byte[] nine = policies.signed(9);
    store.content = nine.clone();
    store.failLoad = true;
    PolicyService service = start(1);
    assertThat(service.epoch()).isEqualTo(1);
    assertThat(service.storedPolicy()).isEqualTo(StoredPolicy.UNREADABLE);

    byte[] three = policies.signed(3);
    assertThat(service.accept(three)).isEqualTo(PolicyDecision.NOT_STORED);
    assertThat(service.epoch()).isEqualTo(1);
    assertThat(store.saves).isEmpty();

    store.failLoad = false;
    assertThat(service.accept(three)).isEqualTo(PolicyDecision.LOWER_EPOCH);
    assertThat(service.epoch()).isEqualTo(9);
    assertThat(service.storedPolicy()).isEqualTo(StoredPolicy.IN_USE);
    assertThat(store.content).containsExactly(nine);
    assertThat(store.saves).isEmpty();
  }

  @Test
  void aFailedSaveAppliesNothingAndCanBeRetried() {
    PolicyService service = start(1);
    byte[] two = policies.signed(2);
    store.failSave = true;
    assertThat(service.accept(two)).isEqualTo(PolicyDecision.NOT_STORED);
    assertThat(service.epoch()).isEqualTo(1);

    store.failSave = false;
    int loads = store.loads;
    assertThat(service.accept(two)).isEqualTo(PolicyDecision.APPLIED);
    assertThat(store.loads).isEqualTo(loads + 1);
    service.accept(policies.signed(3));
    assertThat(store.loads).isEqualTo(loads + 1);
  }

  @Test
  void aSaveThatFailedButWroteNeverLetsTheStoredEpochFall() {
    PolicyService service = start(1);
    byte[] eight = policies.signed(8);
    store.failSave = true;
    store.writeBeforeFailing = true;
    assertThat(service.accept(eight)).isEqualTo(PolicyDecision.NOT_STORED);
    assertThat(service.epoch()).isEqualTo(1);

    store.failSave = false;
    assertThat(service.accept(policies.signed(5))).isEqualTo(PolicyDecision.LOWER_EPOCH);
    assertThat(service.epoch()).isEqualTo(8);
    assertThat(service.accept(eight)).isEqualTo(PolicyDecision.SAME);
    assertThat(store.content).containsExactly(eight);
    assertThat(store.saves).hasSize(1);
  }

  @Test
  void aPolicyThatWasOvertakenWhileItWasVerifiedIsNotStored() {
    PolicyService service = start(1);
    byte[] five = policies.signed(5);
    byte[] six = policies.signed(6);
    List<PolicyDecision> meanwhile = new ArrayList<>();
    policies.counting.duringNextVerify = () -> meanwhile.add(service.accept(six));

    assertThat(service.accept(five)).isEqualTo(PolicyDecision.LOWER_EPOCH);
    assertThat(meanwhile).containsExactly(PolicyDecision.APPLIED);
    assertThat(service.epoch()).isEqualTo(6);
    assertThat(store.saves).containsExactly(six);
  }

  @Test
  void twoPoliciesOfOneEpochAtOnceEndWithTheFirstStored() {
    PolicyService service = start(1);
    byte[] first = policies.signed(5);
    byte[] second = policies.signed(5, 1);
    policies.counting.duringNextVerify = () -> service.accept(first);
    assertThat(service.accept(second)).isEqualTo(PolicyDecision.EQUIVOCATION);
    assertThat(service.equivocation()).contains(new Equivocation(5));
    assertThat(store.saves).containsExactly(first);

    byte[] six = policies.signed(6);
    policies.counting.duringNextVerify = () -> service.accept(six);
    assertThat(service.accept(six)).isEqualTo(PolicyDecision.SAME);
    assertThat(store.saves).containsExactly(first, six);
  }
}
