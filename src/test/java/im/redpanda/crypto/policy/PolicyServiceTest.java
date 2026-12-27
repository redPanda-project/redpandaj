package im.redpanda.crypto.policy;

import static im.redpanda.crypto.policy.TestPolicies.ED25519;
import static im.redpanda.crypto.policy.TestPolicies.L_H1;
import static im.redpanda.crypto.policy.TestPolicies.L_H2;
import static im.redpanda.crypto.policy.TestPolicies.SLH_DSA;
import static im.redpanda.crypto.policy.TestPolicies.SUITES;
import static im.redpanda.crypto.policy.TestPolicies.rule;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.UnknownFieldSet;
import im.redpanda.crypto.Layer;
import im.redpanda.crypto.proto.CryptoPolicy;
import im.redpanda.crypto.proto.SignedPolicy;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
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

    assertThat(service.accept(handedIn).decision()).isEqualTo(PolicyDecision.APPLIED);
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

    assertThat(service.accept(three).decision()).isEqualTo(PolicyDecision.SAME);
    assertThat(service.accept(two).decision()).isEqualTo(PolicyDecision.LOWER_EPOCH);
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
    assertThat(service.accept(policies.withBadSignature(other, ED25519)).decision())
        .isEqualTo(PolicyDecision.BAD_SIGNATURE);
    assertThat(verified).containsExactly(ED25519);
    assertThat(service.equivocation()).isEmpty();

    verified.clear();
    assertThat(service.accept(policies.signed(other)).decision())
        .isEqualTo(PolicyDecision.EQUIVOCATION);
    assertThat(verified).containsExactly(ED25519, ED25519, SLH_DSA);
    assertThat(service.equivocation()).contains(new Equivocation(5, true));

    verified.clear();
    assertThat(service.accept(policies.signed(5, 2)).decision())
        .isEqualTo(PolicyDecision.EQUIVOCATION);
    assertThat(verified).containsExactly(ED25519);

    assertThat(service.signedPolicy()).containsExactly(five);
    assertThat(store.saves).containsExactly(five);
    // the next epoch ends it, the finding stays
    assertThat(service.accept(policies.signed(6)).decision()).isEqualTo(PolicyDecision.APPLIED);
    assertThat(service.equivocation()).contains(new Equivocation(5, true));
  }

  @Test
  void aMangledCopySentFirstDoesNotSilenceTheSecondPolicy() {
    PolicyService service = start(5);
    byte[] other = policies.bytes(5, 1, TestPolicies.baselineRules(), TestPolicies.SIG_SETS);
    var verified = policies.counting.verified;

    verified.clear();
    assertThat(service.accept(policies.withBadSignature(other, SLH_DSA)).decision())
        .isEqualTo(PolicyDecision.BAD_SIGNATURE);
    assertThat(verified).containsExactly(ED25519, ED25519, SLH_DSA);
    assertThat(service.equivocation()).contains(new Equivocation(5, false));

    assertThat(service.accept(policies.signed(other)).decision())
        .isEqualTo(PolicyDecision.EQUIVOCATION);
    assertThat(service.equivocation()).contains(new Equivocation(5, true));
  }

  @Test
  void theFullChecksOfAnEpochAreLimited() {
    PolicyService service = start(5);
    byte[] other = policies.bytes(5, 1, TestPolicies.baselineRules(), TestPolicies.SIG_SETS);
    byte[] halfSigned = policies.withBadSignature(other, SLH_DSA);
    var verified = policies.counting.verified;
    for (int i = 0; i < EquivocationWatch.MAX_FULL_CHECKS_PER_EPOCH; i++) {
      assertThat(service.accept(halfSigned).decision()).isEqualTo(PolicyDecision.BAD_SIGNATURE);
    }

    verified.clear();
    assertThat(service.accept(halfSigned).decision()).isEqualTo(PolicyDecision.EQUIVOCATION);
    assertThat(verified).containsExactly(ED25519);
    assertThat(service.equivocation()).contains(new Equivocation(5, false));
  }

  @Test
  void aProofOfOneEpochSaysNothingAboutTheNext() {
    PolicyService service = start(5);
    for (int i = 0; i < EquivocationWatch.MAX_FULL_CHECKS_PER_EPOCH; i++) {
      service.accept(
          policies.withBadSignature(
              policies.bytes(5, 1, TestPolicies.baselineRules(), TestPolicies.SIG_SETS), SLH_DSA));
    }
    service.accept(policies.signed(6));
    byte[] other = policies.bytes(6, 1, TestPolicies.baselineRules(), TestPolicies.SIG_SETS);
    var verified = policies.counting.verified;

    verified.clear();
    assertThat(service.accept(policies.withBadSignature(other, SLH_DSA)).decision())
        .isEqualTo(PolicyDecision.BAD_SIGNATURE);
    assertThat(verified).containsExactly(ED25519, ED25519, SLH_DSA);
    assertThat(service.equivocation()).contains(new Equivocation(6, false));
  }

  @Test
  void aLaterSuspicionKeepsTheProofOfAnEarlierEpoch() {
    PolicyService service = start(5);
    assertThat(service.provenEquivocation()).isEmpty();
    service.accept(policies.signed(5, 1));
    service.accept(policies.signed(6));
    byte[] other = policies.bytes(6, 1, TestPolicies.baselineRules(), TestPolicies.SIG_SETS);
    service.accept(policies.withBadSignature(other, SLH_DSA));

    assertThat(service.equivocation()).contains(new Equivocation(6, false));
    assertThat(service.provenEquivocation()).contains(new Equivocation(5, true));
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
    assertThat(service.accept(policies.signed(8)).decision()).isEqualTo(PolicyDecision.APPLIED);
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
    assertThat(service.equivocation()).contains(new Equivocation(2, true));
    var verified = policies.counting.verified;
    verified.clear();
    assertThat(service.accept(policies.signed(2)).decision())
        .isEqualTo(PolicyDecision.EQUIVOCATION);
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
  void anUnreadableStoreIsReadAgainBeforeAnythingIsVerified() {
    byte[] nine = policies.signed(9);
    store.content = nine.clone();
    store.failLoad = true;
    PolicyService service = start(1);
    assertThat(service.epoch()).isEqualTo(1);
    assertThat(service.storedPolicy()).isEqualTo(StoredPolicy.UNREADABLE);

    byte[] three = policies.signed(3);
    var verified = policies.counting.verified;
    verified.clear();
    assertThat(service.accept(three).decision()).isEqualTo(PolicyDecision.NOT_STORED);
    assertThat(verified).isEmpty();
    assertThat(service.epoch()).isEqualTo(1);
    assertThat(store.saves).isEmpty();

    store.failLoad = false;
    assertThat(service.accept(three).decision()).isEqualTo(PolicyDecision.LOWER_EPOCH);
    assertThat(service.epoch()).isEqualTo(9);
    assertThat(service.storedPolicy()).isEqualTo(StoredPolicy.IN_USE);
    assertThat(store.saves).containsExactly(nine);
  }

  @Test
  void aStoreThatDoesNotWriteCostsNoSecondVerification() {
    PolicyService service = start(1);
    byte[] three = policies.signed(3);
    byte[] two = policies.signed(2);
    store.failSave = true;
    assertThat(service.accept(three).decision()).isEqualTo(PolicyDecision.NOT_STORED);

    var verified = policies.counting.verified;
    verified.clear();
    for (int i = 0; i < 50; i++) {
      assertThat(service.accept(three).decision()).isEqualTo(PolicyDecision.NOT_STORED);
      assertThat(service.accept(two).decision()).isEqualTo(PolicyDecision.NOT_STORED);
    }
    assertThat(verified).isEmpty();
    assertThat(service.epoch()).isEqualTo(1);

    store.failSave = false;
    assertThat(service.accept(two).decision()).isEqualTo(PolicyDecision.LOWER_EPOCH);
    assertThat(service.epoch()).isEqualTo(3);
    assertThat(store.content).containsExactly(three);
    // only the older one, which is judged by its epoch, was looked at
    assertThat(verified).isEmpty();
  }

  @Test
  void aPendingPolicyIsWrittenWhenTriedAgain() {
    PolicyService service = start(1);
    assertThat(service.retryPending()).isEmpty();
    byte[] three = policies.signed(3);
    store.failSave = true;
    service.accept(three);
    assertThat(service.retryPending()).contains(PolicyDecision.NOT_STORED);
    assertThat(service.epoch()).isEqualTo(1);

    store.failSave = false;
    assertThat(service.retryPending()).contains(PolicyDecision.APPLIED);
    assertThat(service.epoch()).isEqualTo(3);
    assertThat(store.content).containsExactly(three);
    assertThat(service.retryPending()).isEmpty();
    assertThat(store.saves).containsExactly(three);
  }

  @Test
  void aRejectedStoredPolicyIsNotVerifiedAgainWhileTheStoreDoesNotWrite() {
    store.content = policies.withBadSignature(bytesOfEpoch(9), SLH_DSA);
    PolicyService service = start(1);
    store.failSave = true;
    service.accept(policies.signed(3));

    var verified = policies.counting.verified;
    verified.clear();
    assertThat(service.accept(policies.signed(3)).decision()).isEqualTo(PolicyDecision.NOT_STORED);
    assertThat(verified).isEmpty();
  }

  private byte[] bytesOfEpoch(long epoch) {
    return policies.bytes(epoch, 0, TestPolicies.baselineRules(), TestPolicies.SIG_SETS);
  }

  @Test
  void aFailedSaveAppliesNothingAndCanBeRetried() {
    PolicyService service = start(1);
    byte[] two = policies.signed(2);
    store.failSave = true;
    assertThat(service.accept(two).decision()).isEqualTo(PolicyDecision.NOT_STORED);
    assertThat(service.epoch()).isEqualTo(1);

    store.failSave = false;
    int loads = store.loads;
    assertThat(service.accept(two).decision()).isEqualTo(PolicyDecision.SAME);
    assertThat(service.epoch()).isEqualTo(2);
    assertThat(store.loads).isEqualTo(loads + 1);
    service.accept(policies.signed(3));
    assertThat(store.loads).isEqualTo(loads + 1);
  }

  @Test
  void whatWasWrittenButNotConfirmedIsWrittenAgainBeforeItApplies() {
    PolicyService service = start(1);
    byte[] six = policies.signed(6);
    byte[] seven = policies.signed(7);
    service.accept(six);
    store.failSave = true;
    store.writeBeforeFailing = true;
    assertThat(service.accept(seven).decision()).isEqualTo(PolicyDecision.NOT_STORED);

    AppliedPolicy before = service.current();
    assertThat(service.accept(seven).decision()).isEqualTo(PolicyDecision.NOT_STORED);
    assertThat(service.current()).isSameAs(before);
    assertThat(service.epoch()).isEqualTo(6);

    store.failSave = false;
    int saves = store.saves.size();
    assertThat(service.accept(seven).decision()).isEqualTo(PolicyDecision.SAME);
    assertThat(service.epoch()).isEqualTo(7);
    assertThat(store.saves).hasSize(saves + 1);
  }

  @Test
  void aNewerPolicyFoundByReadingAgainIsWrittenAgainBeforeItApplies() {
    byte[] nine = policies.signed(9);
    store.content = nine.clone();
    store.failLoad = true;
    PolicyService service = start(1);

    store.failLoad = false;
    store.failSave = true;
    assertThat(service.accept(policies.signed(3)).decision()).isEqualTo(PolicyDecision.NOT_STORED);
    assertThat(service.epoch()).isEqualTo(1);

    store.failSave = false;
    assertThat(service.accept(policies.signed(3)).decision()).isEqualTo(PolicyDecision.LOWER_EPOCH);
    assertThat(service.epoch()).isEqualTo(9);
    assertThat(store.saves).containsExactly(nine);
  }

  @Test
  void aSaveThatFailedButWroteNeverLetsTheStoredEpochFall() {
    PolicyService service = start(1);
    byte[] eight = policies.signed(8);
    store.failSave = true;
    store.writeBeforeFailing = true;
    assertThat(service.accept(eight).decision()).isEqualTo(PolicyDecision.NOT_STORED);
    assertThat(service.epoch()).isEqualTo(1);

    store.failSave = false;
    assertThat(service.accept(policies.signed(5)).decision()).isEqualTo(PolicyDecision.LOWER_EPOCH);
    assertThat(service.epoch()).isEqualTo(8);
    assertThat(service.accept(eight).decision()).isEqualTo(PolicyDecision.SAME);
    assertThat(store.content).containsExactly(eight);
  }

  private static UnknownFieldSet padding(int length) {
    return UnknownFieldSet.newBuilder()
        .addField(
            99,
            UnknownFieldSet.Field.newBuilder()
                .addLengthDelimited(ByteString.copyFrom(new byte[length]))
                .build())
        .build();
  }

  @Test
  void anUnsupportedStoredPolicyIsOnlyReplacedByANewerOne() {
    int tooManyRules = SUITES.policyLimits().maxRules() + 1;
    int tooManyBytes = SUITES.policyLimits().maxSignedPolicyBytes();
    for (byte[] nine :
        List.of(
            policies.beyondTheLimits(9, tooManyRules, 0),
            policies.beyondTheLimits(9, 0, tooManyBytes),
            withoutSignatureSets(9))) {
      store.content = nine.clone();
      store.saves.clear();
      PolicyService service = start(2);
      assertThat(service.storedPolicy()).isEqualTo(StoredPolicy.UNSUPPORTED);
      assertThat(service.storedRejection())
          .get()
          .isIn(PolicyDecision.TOO_LARGE, PolicyDecision.MALFORMED);
      assertThat(service.epoch()).isEqualTo(2);

      var verified = policies.counting.verified;
      for (long epoch : new long[] {4, 9}) {
        byte[] older = policies.signed(epoch);
        verified.clear();
        assertThat(service.accept(older).decision()).isEqualTo(PolicyDecision.SUPERSEDED);
        assertThat(verified).isEmpty();
      }
      assertThat(store.content).containsExactly(nine);

      assertThat(service.accept(policies.signed(10)).decision()).isEqualTo(PolicyDecision.APPLIED);
      assertThat(service.storedPolicy()).isEqualTo(StoredPolicy.IN_USE);
      assertThat(service.storedRejection()).isEmpty();
    }
  }

  /** A policy of this root in a form this build does not allow, signed for real. */
  /** The same signed policy in an envelope above the size this build takes. */
  private static byte[] oversized(byte[] signedPolicy) throws InvalidProtocolBufferException {
    return SignedPolicy.parseFrom(signedPolicy).toBuilder()
        .setUnknownFields(padding(SUITES.policyLimits().maxSignedPolicyBytes()))
        .build()
        .toByteArray();
  }

  private byte[] withoutSignatureSets(long epoch) {
    byte[] bytes =
        CryptoPolicy.newBuilder()
            .setRootProfile(policies.root.profileId())
            .setEpoch(epoch)
            .build()
            .toByteArray();
    return policies.signed(bytes);
  }

  @Test
  void anotherPolicyOfTheEffectiveEpochIsReportedBesideAnUnsupportedStoredOne() {
    store.content = withoutSignatureSets(9);
    PolicyService service = start(5);

    assertThat(service.accept(policies.signed(5, 1)).decision())
        .isEqualTo(PolicyDecision.EQUIVOCATION);
    assertThat(service.provenEquivocation()).contains(new Equivocation(5, true));
    assertThat(store.saves).isEmpty();
  }

  @Test
  void anUnsupportedStoredPolicyOfTheEffectiveEpochProvesTwoPoliciesOfIt() {
    store.content = withoutSignatureSets(5);
    PolicyService service = start(5);

    assertThat(service.storedPolicy()).isEqualTo(StoredPolicy.UNSUPPORTED);
    assertThat(service.provenEquivocation()).contains(new Equivocation(5, true));
  }

  @Test
  void theEffectivePolicyInAnUnsupportedEnvelopeIsNoEquivocation() throws Exception {
    store.content =
        SignedPolicy.parseFrom(policies.signed(5)).toBuilder()
            .setUnknownFields(padding(SUITES.policyLimits().maxSignedPolicyBytes()))
            .build()
            .toByteArray();
    PolicyService service = start(5);

    assertThat(service.storedPolicy()).isEqualTo(StoredPolicy.UNSUPPORTED);
    assertThat(service.equivocation()).isEmpty();
  }

  @Test
  void aStoredPolicyWhoseJudgementBrokeOffIsReadAgain() {
    byte[] nine = policies.signed(9);
    store.content = nine.clone();
    store.failLoad = true;
    PolicyService service = start(1);
    byte[] four = policies.signed(4);
    store.failLoad = false;
    policies.counting.duringNextVerify =
        () -> {
          throw new IllegalStateException("verifier broke");
        };
    assertThatThrownBy(() -> service.accept(four)).hasMessage("verifier broke");

    assertThat(service.accept(four).decision()).isEqualTo(PolicyDecision.LOWER_EPOCH);
    assertThat(service.epoch()).isEqualTo(9);
    assertThat(store.content).containsExactly(nine);
  }

  @Test
  void aProofOfALaterEpochOutlivesTheCheckOfAnEarlierOne() {
    PolicyService service = start(5);
    byte[] other = policies.signed(5, 1);
    byte[] six = policies.signed(6);
    byte[] otherSix = policies.signed(6, 1);
    // the first hook runs in the cheap check, the second one in the full check after it
    policies.counting.duringNextVerify =
        () ->
            policies.counting.duringNextVerify =
                () -> {
                  service.accept(six);
                  service.accept(otherSix);
                };
    assertThat(service.accept(other).decision()).isEqualTo(PolicyDecision.EQUIVOCATION);

    assertThat(service.equivocation()).contains(new Equivocation(6, true));
    assertThat(service.provenEquivocation()).contains(new Equivocation(6, true));
  }

  @Test
  void aPolicyWhoseSaveFailedWhileItWasVerifiedAgainIsWritten() {
    PolicyService service = start(1);
    byte[] five = policies.signed(5);
    policies.counting.duringNextVerify =
        () -> {
          store.failSave = true;
          service.accept(five);
          store.failSave = false;
        };

    assertThat(service.accept(five).decision()).isEqualTo(PolicyDecision.APPLIED);
    assertThat(service.epoch()).isEqualTo(5);
    assertThat(store.content).containsExactly(five);
  }

  @Test
  void anUnsupportedStoredPolicyThatTheBaselineHasOvertakenIsOnlyOutdated() {
    store.content = withoutSignatureSets(3);
    PolicyService service = start(5);

    assertThat(service.storedPolicy()).isEqualTo(StoredPolicy.OUTDATED);
    assertThat(service.storedRejection()).isEmpty();
  }

  @Test
  void aDamagedStoredPolicyDoesNotHoldTheNodeBack() {
    byte[] nine = policies.beyondTheLimits(9, SUITES.policyLimits().maxRules() + 1, 0);
    nine[nine.length - 1] ^= 1;
    store.content = nine;
    PolicyService service = start(2);
    assertThat(service.storedPolicy()).isEqualTo(StoredPolicy.REJECTED);
    assertThat(service.accept(policies.signed(4)).decision()).isEqualTo(PolicyDecision.APPLIED);
    assertThat(service.storedRejection()).isEmpty();
  }

  @Test
  void nothingUnsignedIsKeptOrPassedOn() {
    PolicyService service = start(1);
    byte[] two = policies.signed(2);
    // an unknown field 15 behind the envelope
    byte[] padded = Arrays.copyOf(two, two.length + 3);
    padded[two.length] = 0x7A;
    padded[two.length + 1] = 1;

    assertThat(service.accept(padded).decision()).isEqualTo(PolicyDecision.APPLIED);
    assertThat(store.content).containsExactly(two);
    assertThat(service.signedPolicy()).containsExactly(two);
  }

  @Test
  void theCallerCannotChangeWhatIsBeingAccepted() {
    PolicyService service = start(1);
    store.failSave = true;
    service.accept(policies.signed(2));
    store.failSave = false;
    byte[] three = policies.signed(3);
    byte[] handedIn = three.clone();
    // the pending write runs inside accept, before the input is looked at
    store.duringSave = () -> Arrays.fill(handedIn, (byte) 0);

    assertThat(service.accept(handedIn).decision()).isEqualTo(PolicyDecision.APPLIED);
    assertThat(service.signedPolicy()).containsExactly(three);
  }

  @Test
  void anOlderPolicyIsNotWrittenOverANewerOneByAnotherThread() throws Exception {
    PolicyService service = start(1);
    byte[] five = policies.signed(5);
    byte[] six = policies.signed(6);
    CountDownLatch saving = new CountDownLatch(1);
    CountDownLatch goOn = new CountDownLatch(1);
    Thread first = new Thread(() -> service.accept(five));
    store.duringSave =
        () -> {
          if (Thread.currentThread() == first) {
            saving.countDown();
            try {
              goOn.await();
            } catch (InterruptedException e) {
              throw new IllegalStateException(e);
            }
          }
        };
    first.start();
    saving.await();
    Thread second = new Thread(() -> service.accept(six));
    second.start();
    // until it either waits for the first one or has overtaken it
    while (second.isAlive() && second.getState() != Thread.State.BLOCKED) {
      Thread.onSpinWait();
    }
    goOn.countDown();
    first.join();
    second.join();

    assertThat(store.content).containsExactly(six);
    assertThat(service.epoch()).isEqualTo(6);
  }

  @Test
  void aPolicyThatWasOvertakenWhileItWasVerifiedIsNotStored() {
    PolicyService service = start(1);
    byte[] five = policies.signed(5);
    byte[] six = policies.signed(6);
    List<PolicyDecision> meanwhile = new ArrayList<>();
    policies.counting.duringNextVerify = () -> meanwhile.add(service.accept(six).decision());

    assertThat(service.accept(five).decision()).isEqualTo(PolicyDecision.SUPERSEDED);
    assertThat(meanwhile).containsExactly(PolicyDecision.APPLIED);
    assertThat(service.epoch()).isEqualTo(6);
    assertThat(store.saves).containsExactly(six);
  }

  @Test
  void aPendingPolicyIsNotReplacedByAnOlderOneVerifiedMeanwhile() {
    PolicyService service = start(1);
    byte[] five = policies.signed(5);
    byte[] six = policies.signed(6);
    policies.counting.duringNextVerify =
        () -> {
          store.failSave = true;
          service.accept(six);
        };
    assertThat(service.accept(five).decision()).isEqualTo(PolicyDecision.SUPERSEDED);

    store.failSave = false;
    assertThat(service.accept(six).decision()).isEqualTo(PolicyDecision.SAME);
    assertThat(service.epoch()).isEqualTo(6);
    assertThat(store.saves).containsExactly(six);
  }

  @Test
  void anOlderStoredPolicyReadAgainDoesNotReplaceAHigherPendingOne() {
    PolicyService service = start(1);
    byte[] five = policies.signed(5);
    byte[] six = policies.signed(6);
    // while six is verified, five is written without confirmation; then six is not written at all
    policies.counting.duringNextVerify =
        () -> {
          store.failSave = true;
          store.writeBeforeFailing = true;
          service.accept(five);
          store.writeBeforeFailing = false;
        };
    assertThat(service.accept(six).decision()).isEqualTo(PolicyDecision.NOT_STORED);
    assertThat(store.content).containsExactly(five);

    store.failSave = false;
    assertThat(service.accept(policies.signed(2)).decision()).isEqualTo(PolicyDecision.LOWER_EPOCH);
    assertThat(service.epoch()).isEqualTo(6);
    assertThat(store.content).containsExactly(six);
  }

  @Test
  void anHonestSenderIsNotBlamedForAPolicyThatWasOvertaken() {
    PolicyService service = start(4);
    service.accept(policies.signed(6));
    PolicyResult five = service.accept(policies.signed(5));
    assertThat(five).isEqualTo(new PolicyResult(PolicyDecision.LOWER_EPOCH, 5));
    assertThat(five.countsAgainstSender(5)).isFalse();
    assertThat(five.countsAgainstSender(7)).isTrue();
  }

  @Test
  void aStoreThatFailsInTurnsDoesNotCostTheStoredPolicyAgain() {
    store.content = policies.signed(6);
    PolicyService service = start(1);
    byte[] seven = policies.signed(7);
    store.failSave = true;
    service.accept(seven);

    var verified = policies.counting.verified;
    verified.clear();
    for (int i = 0; i < 20; i++) {
      store.failLoad = i % 2 == 0;
      assertThat(service.accept(seven).decision()).isEqualTo(PolicyDecision.NOT_STORED);
      assertThat(service.storedPolicy())
          .isEqualTo(store.failLoad ? StoredPolicy.UNREADABLE : StoredPolicy.IN_USE);
    }
    assertThat(verified).isEmpty();
  }

  @Test
  void aStoredPolicyThatReplacesAPendingOneOfItsEpochProvesTwoPoliciesOfIt() {
    PolicyService service = start(1);
    byte[] pending = policies.signed(5);
    byte[] stored = policies.signed(5, 1);
    store.failSave = true;
    service.accept(pending);
    assertThat(service.equivocation()).isEmpty();

    store.content = stored.clone();
    store.failSave = false;
    assertThat(service.retryPending()).contains(PolicyDecision.APPLIED);
    assertThat(service.signedPolicy()).containsExactly(stored);
    assertThat(service.provenEquivocation()).contains(new Equivocation(5, true));

    // the proof is held in memory: after a restart the other policy shows it again
    PolicyService restarted = start(1);
    assertThat(restarted.equivocation()).isEmpty();
    assertThat(restarted.accept(pending).decision()).isEqualTo(PolicyDecision.EQUIVOCATION);
    assertThat(restarted.provenEquivocation()).contains(new Equivocation(5, true));
  }

  @Test
  void thePendingPolicyInAnotherStoredEnvelopeIsNoEquivocation() throws Exception {
    PolicyService service = start(1);
    byte[] five = policies.signed(5);
    store.failSave = true;
    service.accept(five);

    store.content =
        SignedPolicy.parseFrom(five).toBuilder().setUnknownFields(padding(4)).build().toByteArray();
    store.failSave = false;
    assertThat(service.retryPending()).contains(PolicyDecision.APPLIED);
    assertThat(service.equivocation()).isEmpty();
  }

  @Test
  void anUnsupportedStoredPolicyOfThePendingEpochProvesTwoPoliciesOfIt() {
    PolicyService service = start(1);
    store.failSave = true;
    service.accept(policies.signed(5));

    store.content = withoutSignatureSets(5);
    service.retryPending();
    assertThat(service.storedPolicy()).isEqualTo(StoredPolicy.UNSUPPORTED);
    assertThat(service.provenEquivocation()).contains(new Equivocation(5, true));
  }

  @Test
  void anUnsupportedStoredPolicyFoundAfterTheVerificationProvesTwoPoliciesOfItsEpoch() {
    PolicyService service = start(1);
    byte[] unsupported = withoutSignatureSets(5);
    policies.counting.duringNextVerify =
        () -> {
          store.failSave = true;
          service.accept(policies.signed(3));
          store.content = unsupported.clone();
        };

    assertThat(service.accept(policies.signed(5)).decision())
        .isEqualTo(PolicyDecision.EQUIVOCATION);
    assertThat(service.provenEquivocation()).contains(new Equivocation(5, true));
  }

  @Test
  void aSecondPolicyOfTheEffectiveEpochIsProvenWhileAHigherOneIsPending() {
    PolicyService service = start(1);
    byte[] five = policies.signed(5);
    policies.counting.duringNextVerify =
        () -> {
          service.accept(five);
          store.failSave = true;
          service.accept(policies.signed(6));
        };

    assertThat(service.accept(policies.signed(5, 1)).decision())
        .isEqualTo(PolicyDecision.EQUIVOCATION);
    assertThat(service.provenEquivocation()).contains(new Equivocation(5, true));
    assertThat(service.epoch()).isEqualTo(5);
  }

  @Test
  void aSecondPolicyOfAnEpochTakenAsPendingMeanwhileIsProven() {
    PolicyService service = start(1);
    policies.counting.duringNextVerify =
        () -> {
          store.failSave = true;
          service.accept(policies.signed(5));
        };

    assertThat(service.accept(policies.signed(5, 1)).decision())
        .isEqualTo(PolicyDecision.EQUIVOCATION);
    assertThat(service.provenEquivocation()).contains(new Equivocation(5, true));
  }

  @Test
  void theSamePolicyFoundInAnUnsupportedEnvelopeAfterTheVerificationIsNoEquivocation()
      throws Exception {
    PolicyService service = start(1);
    byte[] five = policies.signed(5);
    byte[] enveloped = oversized(five);
    policies.counting.duringNextVerify =
        () -> {
          store.failSave = true;
          service.accept(policies.signed(3));
          store.content = enveloped.clone();
        };

    assertThat(service.accept(five).decision()).isEqualTo(PolicyDecision.SUPERSEDED);
    assertThat(service.storedPolicy()).isEqualTo(StoredPolicy.UNSUPPORTED);
    assertThat(service.equivocation()).isEmpty();
  }

  @Test
  void thePendingPolicyStoredInAnUnsupportedEnvelopeIsNoEquivocation() throws Exception {
    PolicyService service = start(1);
    byte[] five = policies.signed(5);
    store.failSave = true;
    service.accept(five);

    store.content = oversized(five);
    service.retryPending();
    assertThat(service.storedPolicy()).isEqualTo(StoredPolicy.UNSUPPORTED);
    assertThat(service.equivocation()).isEmpty();
  }

  @Test
  void twoPoliciesOfOneEpochAtOnceEndWithTheFirstStored() {
    PolicyService service = start(1);
    byte[] first = policies.signed(5);
    byte[] second = policies.signed(5, 1);
    policies.counting.duringNextVerify = () -> service.accept(first);
    assertThat(service.accept(second).decision()).isEqualTo(PolicyDecision.EQUIVOCATION);
    assertThat(service.equivocation()).contains(new Equivocation(5, true));
    assertThat(store.saves).containsExactly(first);

    byte[] six = policies.signed(6);
    policies.counting.duringNextVerify = () -> service.accept(six);
    assertThat(service.accept(six).decision()).isEqualTo(PolicyDecision.SAME);
    assertThat(store.saves).containsExactly(first, six);
  }
}
