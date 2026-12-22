package im.redpanda.crypto.policy;

import im.redpanda.crypto.proto.CryptoPolicy;
import im.redpanda.crypto.suite.RootPurpose;
import im.redpanda.crypto.suite.SuiteRegistry;
import java.util.Arrays;
import java.util.Optional;

/**
 * Judges a signed policy against one trusted root, cheapest check first: size, envelope, protobuf,
 * epoch range, epoch floor, root profile, comparison with the effective policy, content, form of
 * the signatures, signatures (the cheap one first). Nothing is verified cryptographically before
 * the last step.
 */
final class PolicyVerifier {

  /**
   * @param decision {@link PolicyDecision#APPLIED} means verified and to be applied
   * @param verified present for {@code APPLIED} only
   */
  record Verification(PolicyDecision decision, Optional<Verified> verified) {
    static Verification of(PolicyDecision decision) {
      return new Verification(decision, Optional.empty());
    }
  }

  /** A policy whose root signatures verified, with its wire bytes encoded anew. */
  static final class Verified {
    private final PolicyContent content;
    private final byte[] signedPolicy;

    private Verified(PolicyContent content, byte[] signedPolicy) {
      this.content = content;
      this.signedPolicy = signedPolicy;
    }

    PolicyContent content() {
      return content;
    }

    /** A copy. */
    byte[] signedPolicy() {
      return signedPolicy.clone();
    }
  }

  private final SuiteRegistry registry;
  private final RootProfile root;
  private final long minPolicyEpoch;

  PolicyVerifier(SuiteRegistry registry, TrustedRoot root) {
    this.registry = registry;
    this.root = root.profile();
    this.minPolicyEpoch = root.minPolicyEpoch();
  }

  /**
   * @param wire a {@code SignedPolicy}
   * @param effective the policy in effect, empty to verify a policy on its own
   * @param watch told about another policy of the effective epoch
   */
  Verification verify(byte[] wire, Optional<PolicyContent> effective, EquivocationWatch watch) {
    try {
      return judge(wire, effective, watch);
    } catch (PolicyException e) {
      return Verification.of(e.decision());
    }
  }

  private Verification judge(
      byte[] wire, Optional<PolicyContent> effective, EquivocationWatch watch)
      throws PolicyException {
    PolicyEnvelope envelope = PolicyEnvelope.decode(registry, wire);
    byte[] bytes = envelope.policy();
    CryptoPolicy message = PolicyContent.parse(bytes);
    // uint64 on the wire: values from 2^63 are negative here
    if (message.getEpoch() <= 0) {
      return Verification.of(PolicyDecision.MALFORMED);
    }
    if (message.getEpoch() < minPolicyEpoch) {
      return Verification.of(PolicyDecision.BELOW_FLOOR);
    }
    if (message.getRootProfile() != root.id()) {
      return Verification.of(PolicyDecision.WRONG_ROOT);
    }
    boolean sameEpoch = false;
    if (effective.isPresent()) {
      PolicyContent current = effective.get();
      if (message.getEpoch() < current.epoch()) {
        return Verification.of(PolicyDecision.LOWER_EPOCH);
      }
      sameEpoch = message.getEpoch() == current.epoch();
    }
    if (sameEpoch && Arrays.equals(bytes, effective.get().bytes())) {
      return Verification.of(PolicyDecision.SAME);
    }
    PolicyContent content = PolicyContent.of(registry.policyLimits(), message, bytes);
    if (!root.hasShape(envelope.rootSigs())) {
      return Verification.of(PolicyDecision.SIGNATURE_SHAPE);
    }
    if (sameEpoch) {
      return Verification.of(secondOfItsEpoch(content, envelope, watch));
    }
    if (!root.verify(RootPurpose.POLICY, bytes, envelope.rootSigs())) {
      return Verification.of(PolicyDecision.BAD_SIGNATURE);
    }
    byte[] kept = PolicyEnvelope.encode(registry, bytes, envelope.rootSigs());
    return new Verification(PolicyDecision.APPLIED, Optional.of(new Verified(content, kept)));
  }

  private PolicyDecision secondOfItsEpoch(
      PolicyContent content, PolicyEnvelope envelope, EquivocationWatch watch) {
    byte[] bytes = envelope.policy();
    // without the key of the cheap signature nobody can spend the full check
    if (!root.verifyCheapest(RootPurpose.POLICY, bytes, envelope.rootSigs())) {
      return PolicyDecision.BAD_SIGNATURE;
    }
    if (watch.isFound(content.epoch())) {
      return PolicyDecision.EQUIVOCATION;
    }
    if (!watch.claim(content.epoch())) {
      return PolicyDecision.EQUIVOCATION_UNCHECKED;
    }
    if (!root.verify(RootPurpose.POLICY, bytes, envelope.rootSigs())) {
      return PolicyDecision.BAD_SIGNATURE;
    }
    watch.found(content.epoch());
    return PolicyDecision.EQUIVOCATION;
  }
}
