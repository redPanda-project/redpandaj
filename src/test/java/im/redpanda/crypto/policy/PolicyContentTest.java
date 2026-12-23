package im.redpanda.crypto.policy;

import static im.redpanda.crypto.policy.TestPolicies.ED25519;
import static im.redpanda.crypto.policy.TestPolicies.L_H1;
import static im.redpanda.crypto.policy.TestPolicies.ML_DSA;
import static im.redpanda.crypto.policy.TestPolicies.SIG_SETS;
import static im.redpanda.crypto.policy.TestPolicies.SUITES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.ByteString;
import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.SuiteId;
import im.redpanda.crypto.proto.CryptoPolicy;
import im.redpanda.crypto.proto.SigSet;
import im.redpanda.crypto.proto.Signature;
import im.redpanda.crypto.proto.SignedPolicy;
import im.redpanda.crypto.proto.SuiteRule;
import java.util.List;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/** The form of a policy and of its envelope. */
class PolicyContentTest {

  private static CryptoPolicy.Builder valid() {
    return CryptoPolicy.newBuilder()
        .setRootProfile(0x8001)
        .setEpoch(1)
        .addRules(SuiteRule.newBuilder().setSuiteId(0x0111).setStateValue(2))
        .addNodeSigSets(SigSet.newBuilder().addAlgIds(0x0201).addAlgIds(0x0203));
  }

  private static PolicyContent decode(CryptoPolicy.Builder message) throws PolicyException {
    return PolicyContent.decode(SUITES, message.build().toByteArray());
  }

  private static void assertTooLarge(CryptoPolicy.Builder message) {
    assertThatThrownBy(() -> decode(message))
        .isInstanceOfSatisfying(
            PolicyException.class,
            e -> assertThat(e.decision()).isEqualTo(PolicyDecision.TOO_LARGE));
  }

  private static void assertMalformed(CryptoPolicy.Builder message) {
    assertThatThrownBy(() -> decode(message))
        .isInstanceOfSatisfying(
            PolicyException.class,
            e -> assertThat(e.decision()).isEqualTo(PolicyDecision.MALFORMED));
  }

  @Test
  void theEncodedFormDecodesToTheSameValues() throws Exception {
    List<im.redpanda.crypto.policy.SuiteRule> rules =
        List.of(
            new im.redpanda.crypto.policy.SuiteRule(L_H1, SuiteState.SUNSET, -1),
            new im.redpanda.crypto.policy.SuiteRule(SuiteId.of(0x7777), SuiteState.ACTIVE, 9));
    PolicyContent encoded =
        PolicyContent.encode(
            SUITES, 1, Long.MAX_VALUE, 0, rules, List.of(List.of(ML_DSA, ED25519)));
    PolicyContent decoded = PolicyContent.decode(SUITES, encoded.bytes());

    assertThat(decoded.rootProfile()).isEqualTo(1);
    assertThat(decoded.epoch()).isEqualTo(Long.MAX_VALUE);
    assertThat(decoded.issuedAt()).isZero();
    assertThat(decoded.rules()).isEqualTo(rules);
    assertThat(decoded.sigSets()).containsExactly(List.of(ED25519, ML_DSA));
    assertThat(decode(valid().setRootProfile(0xFFFF).setIssuedAt(Long.MAX_VALUE)).rootProfile())
        .isEqualTo(0xFFFF);
  }

  @Test
  void unknownIdsAreKeptAndAnUnknownStateIsForbidden() throws Exception {
    PolicyContent content =
        decode(
            valid()
                .addRules(SuiteRule.newBuilder().setSuiteId(0xFFFF).setStateValue(17))
                .addNodeSigSets(SigSet.newBuilder().addAlgIds(0xFFFF)));
    assertThat(content.rules().get(1).state()).isEqualTo(SuiteState.FORBIDDEN);
    assertThat(content.sigSets().get(1)).containsExactly(AlgId.of(0xFFFF));
    for (SuiteState state : SuiteState.values()) {
      assertThat(SuiteState.fromWire(state.wire().getNumber())).isEqualTo(state);
      assertThat(state.wire().name()).isEqualTo(state.name());
    }
  }

  @Test
  void valuesOutOfRangeAreMalformed() {
    assertMalformed(valid().setRootProfile(0));
    assertMalformed(valid().setRootProfile(0x10000));
    assertMalformed(valid().setRootProfile(-1));
    assertMalformed(valid().setEpoch(0));
    assertMalformed(valid().setEpoch(Long.MIN_VALUE));
    assertMalformed(valid().setIssuedAt(-1));
    assertMalformed(valid().addRules(SuiteRule.newBuilder().setSuiteId(0x10000)));
    assertMalformed(valid().addRules(SuiteRule.newBuilder().setSuiteId(0x0111)));
    assertMalformed(valid().clearNodeSigSets());
    assertMalformed(valid().addNodeSigSets(SigSet.getDefaultInstance()));
    assertMalformed(valid().addNodeSigSets(SigSet.newBuilder().addAlgIds(2).addAlgIds(2)));
    assertMalformed(valid().addNodeSigSets(SigSet.newBuilder().addAlgIds(3).addAlgIds(2)));
    assertMalformed(valid().addNodeSigSets(SigSet.newBuilder().addAlgIds(0x10000)));
  }

  @Test
  void theListLimitsHoldAtTheirExactValues() throws Exception {
    CryptoPolicy.Builder full = valid().clearRules().clearNodeSigSets();
    IntStream.range(0, 64).forEach(i -> full.addRules(SuiteRule.newBuilder().setSuiteId(i)));
    SigSet.Builder eight = SigSet.newBuilder();
    IntStream.range(1, 9).forEach(eight::addAlgIds);
    IntStream.range(0, 8).forEach(i -> full.addNodeSigSets(eight));
    assertThat(decode(full).rules()).hasSize(64);

    assertTooLarge(full.clone().addRules(SuiteRule.newBuilder().setSuiteId(64)));
    assertTooLarge(full.clone().addNodeSigSets(eight));
    assertTooLarge(valid().addNodeSigSets(eight.clone().addAlgIds(9)));
  }

  @Test
  void theEncoderRefusesWhatAReceiverWouldNotDecode() {
    assertThatThrownBy(() -> PolicyContent.encode(SUITES, 1, 0, 0, List.of(), SIG_SETS))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void theEnvelopeBoundsSizeAndSignatureCountAndDropsNothingSigned() throws Exception {
    byte[] policy = {1, 2, 3};
    SignedPolicy.Builder message = SignedPolicy.newBuilder().setPolicy(ByteString.copyFrom(policy));
    IntStream.range(1, 9)
        .forEach(i -> message.addRootSigs(Signature.newBuilder().setAlgId(i).build()));
    byte[] wire = message.build().toByteArray();
    assertThat(PolicyEnvelope.decode(SUITES, wire).policy()).containsExactly(policy);
    assertThat(PolicyEnvelope.decode(SUITES, wire).rootSigs().size()).isEqualTo(8);

    byte[] nine = message.addRootSigs(Signature.newBuilder().setAlgId(9)).build().toByteArray();
    assertThatThrownBy(() -> PolicyEnvelope.decode(SUITES, nine)).hasMessageContaining("TOO_LARGE");
    byte[] large = new byte[SUITES.policyLimits().maxSignedPolicyBytes() + 1];
    assertThatThrownBy(() -> PolicyEnvelope.decode(SUITES, large))
        .hasMessageContaining("TOO_LARGE");

    TestPolicies policies = new TestPolicies(TestRoots.TESTNET);
    byte[] signed = policies.signed(1);
    byte[] extended = java.util.Arrays.copyOf(signed, signed.length + 3);
    // an unknown field 15 with one byte
    extended[signed.length] = 0x7A;
    extended[signed.length + 1] = 1;
    PolicyEnvelope envelope = PolicyEnvelope.decode(SUITES, extended);
    assertThat(PolicyEnvelope.encode(SUITES, envelope.policy(), envelope.rootSigs()))
        .containsExactly(signed);
  }
}
