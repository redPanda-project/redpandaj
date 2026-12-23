package im.redpanda.crypto.identity;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.policy.MemoryPolicyStore;
import im.redpanda.crypto.policy.PolicyDecision;
import im.redpanda.crypto.policy.PolicyService;
import im.redpanda.crypto.policy.TestPolicies;
import im.redpanda.crypto.policy.TestRoots;
import im.redpanda.crypto.suite.BundleLimits;
import im.redpanda.crypto.suite.Protocol24Suites;
import im.redpanda.crypto.suite.SignatureSet;
import im.redpanda.crypto.suite.SuiteRegistry;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** Rule (c) of the bundle verification, answered by the policy in effect. */
class BundlePolicyWiringTest {

  @Test
  void aCachedBundleIsJudgedByTheNewPolicyAtOnce() throws Exception {
    TestPolicies policies = new TestPolicies(TestRoots.TESTNET);
    PolicyService service = policies.service(1, new MemoryPolicyStore());
    BundleLimits limits = Protocol24Suites.registry().bundleLimits();
    CountingRegistry registry = new CountingRegistry(limits);
    long now = 1_800_000_000L;
    BundleVerifier verifier =
        new BundleVerifier(registry.registry, () -> now, service::acceptsSigSet);
    byte[] bundle = signedBundle(registry.registry, now + 3600);
    Fingerprint fingerprint = verifier.verify(bundle).fingerprint();
    assertThat(verifier.find(fingerprint)).isPresent();

    byte[] stricter =
        policies.signed(
            policies.bytes(
                2,
                0,
                TestPolicies.baselineRules(),
                List.of(List.of(TestPolicies.ED25519, TestPolicies.SLH_DSA))));
    assertThat(service.accept(stricter).decision()).isEqualTo(PolicyDecision.APPLIED);

    assertThat(verifier.find(fingerprint)).isEmpty();
  }

  private static byte[] signedBundle(SuiteRegistry registry, long notAfter) throws Exception {
    Map<AlgId, PrivateKey> privateKeys = new LinkedHashMap<>();
    List<PublicKey> publicKeys = new ArrayList<>();
    for (SignatureSet.Member member :
        registry.anchorSet("anchor-node-v1").orElseThrow().members()) {
      var pair = member.signer().deriveKeyPair(new byte[member.signer().seedLength()], new byte[0]);
      privateKeys.put(member.algId(), pair.privateKey());
      publicKeys.add(pair.publicKey());
    }
    IdentityAnchor anchor = IdentityAnchor.of(registry, publicKeys);
    byte[] content =
        BundleContent.encode(
                registry,
                anchor,
                ProofOfWork.search(registry, anchor.fingerprint()),
                1,
                notAfter,
                TestIdentity.SIG_KEYS,
                List.of(TestIdentity.HOP_KEY),
                TestIdentity.SUITES)
            .bytes();
    byte[] context = SignedBundle.SIGNATURE_CONTEXT.getBytes(StandardCharsets.US_ASCII);
    return SignedBundle.encode(
        registry, content, anchor.signatureSet().sign(privateKeys, context, content));
  }
}
