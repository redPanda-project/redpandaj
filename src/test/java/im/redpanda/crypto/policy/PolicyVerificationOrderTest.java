package im.redpanda.crypto.policy;

import static im.redpanda.crypto.policy.TestPolicies.ED25519;
import static im.redpanda.crypto.policy.TestPolicies.SLH_DSA;
import static im.redpanda.crypto.policy.TestPolicies.SUITES;
import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.ByteString;
import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.SignatureBlock;
import im.redpanda.crypto.proto.CryptoPolicy;
import im.redpanda.crypto.proto.Signature;
import im.redpanda.crypto.proto.SignedPolicy;
import java.util.List;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/**
 * The order of the checks: every case carries all faults of the later stages as well, and no
 * signature is verified before the last stage.
 */
class PolicyVerificationOrderTest {

  private static final long EFFECTIVE = 10;
  private static final long FLOOR = 5;

  private final TestPolicies policies = new TestPolicies(TestRoots.TESTNET);
  private final MemoryPolicyStore store = new MemoryPolicyStore();
  private final byte[] baseline = policies.signed(EFFECTIVE);
  private final PolicyService service =
      new PolicyService(SUITES, policies.trusted(FLOOR, baseline), store);

  private void assertRefused(byte[] wire, PolicyDecision expected, AlgId... verified) {
    policies.counting.verified.clear();
    assertThat(service.accept(wire)).isEqualTo(expected);
    assertThat(policies.counting.verified).containsExactly(verified);
    assertThat(store.saves).isEmpty();
    assertThat(service.signedPolicy()).containsExactly(baseline);
  }

  /** Signatures that are neither of the right shape nor valid. */
  private static byte[] unsigned(byte[] policy) {
    return SignedPolicy.newBuilder()
        .setPolicy(ByteString.copyFrom(policy))
        .addRootSigs(Signature.newBuilder().setAlgId(1))
        .build()
        .toByteArray();
  }

  /** A policy with no signature set, which is a fault of its content. */
  private static byte[] broken(int rootProfile, long epoch) {
    return CryptoPolicy.newBuilder()
        .setRootProfile(rootProfile)
        .setEpoch(epoch)
        .build()
        .toByteArray();
  }

  @Test
  void theSizeComesBeforeTheEnvelope() {
    byte[] garbage = new byte[SUITES.policyLimits().maxSignedPolicyBytes() + 1];
    java.util.Arrays.fill(garbage, (byte) 0xFF);
    assertRefused(garbage, PolicyDecision.TOO_LARGE);
  }

  @Test
  void theEnvelopeComesBeforeThePolicy() {
    assertRefused(new byte[] {-1, -1, -1}, PolicyDecision.MALFORMED);
    SignedPolicy.Builder many =
        SignedPolicy.newBuilder().setPolicy(ByteString.copyFrom(broken(1, 1)));
    IntStream.range(1, 10).forEach(i -> many.addRootSigs(Signature.newBuilder().setAlgId(i)));
    assertRefused(many.build().toByteArray(), PolicyDecision.TOO_LARGE);
  }

  @Test
  void theProtobufComesBeforeTheEpoch() {
    assertRefused(unsigned(new byte[] {-1, -1, -1}), PolicyDecision.MALFORMED);
  }

  @Test
  void theEpochRangeComesBeforeTheFloor() {
    assertRefused(unsigned(broken(1, 0)), PolicyDecision.MALFORMED);
    assertRefused(unsigned(broken(1, -1)), PolicyDecision.MALFORMED);
  }

  @Test
  void theFloorComesBeforeTheRootProfile() {
    assertRefused(unsigned(broken(1, FLOOR - 1)), PolicyDecision.BELOW_FLOOR);
  }

  @Test
  void theRootProfileComesBeforeTheEpochComparison() {
    assertRefused(unsigned(broken(1, FLOOR)), PolicyDecision.WRONG_ROOT);
    // the truncated form of this root's id is another one
    assertRefused(unsigned(broken(0x18001, EFFECTIVE + 1)), PolicyDecision.WRONG_ROOT);
  }

  @Test
  void theEpochComparisonComesBeforeTheContent() {
    assertRefused(unsigned(broken(0x8001, FLOOR)), PolicyDecision.LOWER_EPOCH);
    assertRefused(unsigned(broken(0x8001, EFFECTIVE - 1)), PolicyDecision.LOWER_EPOCH);
  }

  @Test
  void theEffectivePolicyIsKnownByItsSignedBytesAlone() throws Exception {
    byte[] bytes = PolicyEnvelope.decode(SUITES, baseline).policy();
    assertRefused(unsigned(bytes), PolicyDecision.SAME);
  }

  @Test
  void theContentComesBeforeTheSignatures() {
    assertRefused(unsigned(broken(0x8001, EFFECTIVE + 1)), PolicyDecision.MALFORMED);
    assertRefused(unsigned(broken(0x8001, EFFECTIVE)), PolicyDecision.MALFORMED);
  }

  @Test
  void theFormOfTheSignaturesComesBeforeTheirVerification() {
    for (long epoch : new long[] {EFFECTIVE, EFFECTIVE + 1}) {
      byte[] policy = policies.bytes(epoch, 1, List.of(), TestPolicies.SIG_SETS);
      List<SignatureBlock.Entry> both = policies.sign(policy).entries();
      assertRefused(unsigned(policy), PolicyDecision.SIGNATURE_SHAPE);
      for (SignatureBlock.Entry only : both) {
        assertRefused(
            policies.wrap(policy, new SignatureBlock(List.of(only))),
            PolicyDecision.SIGNATURE_SHAPE);
      }
      byte[] tooShort = new byte[both.get(1).signature().length - 1];
      assertRefused(
          policies.wrap(
              policy,
              new SignatureBlock(
                  List.of(both.get(0), new SignatureBlock.Entry(SLH_DSA, tooShort)))),
          PolicyDecision.SIGNATURE_SHAPE);
    }
  }

  @Test
  void theCheapSignatureComesFirstAndTheFirstFailureEndsIt() {
    byte[] policy = policies.bytes(EFFECTIVE + 1, 0, List.of(), TestPolicies.SIG_SETS);
    assertRefused(
        policies.withBadSignature(policy, ED25519), PolicyDecision.BAD_SIGNATURE, ED25519);
    assertRefused(
        policies.withBadSignature(policy, SLH_DSA), PolicyDecision.BAD_SIGNATURE, ED25519, SLH_DSA);
  }

  @Test
  void theSignaturesOfAnotherRootDoNotCount() {
    TestPolicies other = new TestPolicies(TestRoots.PRODUCTION);
    byte[] policy = policies.bytes(EFFECTIVE + 1, 0, List.of(), TestPolicies.SIG_SETS);
    assertRefused(other.signed(policy), PolicyDecision.BAD_SIGNATURE, ED25519);
  }

  @Test
  void onlyWhatTheSenderDidCountsAgainstIt() {
    List<PolicyDecision> always =
        List.of(
            PolicyDecision.MALFORMED, PolicyDecision.SIGNATURE_SHAPE, PolicyDecision.BAD_SIGNATURE);
    List<PolicyDecision> afterAHigherClaim =
        List.of(PolicyDecision.LOWER_EPOCH, PolicyDecision.BELOW_FLOOR);
    for (PolicyDecision decision : PolicyDecision.values()) {
      assertThat(decision.countsAgainstSender(false))
          .as(decision.name())
          .isEqualTo(always.contains(decision));
      assertThat(decision.countsAgainstSender(true))
          .as(decision.name())
          .isEqualTo(always.contains(decision) || afterAHigherClaim.contains(decision));
    }
  }
}
