package im.redpanda.crypto.policy;

import im.redpanda.crypto.proto.CryptoPolicy;
import im.redpanda.crypto.proto.CryptoProtoCodec;
import im.redpanda.crypto.proto.MalformedCryptoMessageException;
import im.redpanda.crypto.proto.SignedPolicy;
import im.redpanda.crypto.suite.RootPurpose;
import im.redpanda.crypto.suite.SuiteRegistry;
import java.util.Arrays;
import java.util.Optional;

/**
 * Judges a signed policy against one trusted root, cheapest check first: size, envelope, protobuf,
 * epoch range, epoch floor, root profile, comparison with the effective and the unsupported stored
 * policy, content, form of the signatures, signatures (the cheap one first). Nothing is verified
 * cryptographically before the last step.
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
   * @param unsupportedEpoch the epoch of a stored policy this build cannot use, 0 if there is none;
   *     nothing up to it is verified
   * @param watch told about another policy of the effective epoch
   */
  Verification verify(
      byte[] wire,
      Optional<PolicyContent> effective,
      long unsupportedEpoch,
      EquivocationWatch watch) {
    try {
      return judge(wire, effective, unsupportedEpoch, watch);
    } catch (PolicyException e) {
      return Verification.of(e.decision());
    }
  }

  /**
   * The epoch of a policy that this root signed, whatever this build makes of its content: the
   * limits of the registry do not apply, only {@link PolicyStore#MAX_STORED_BYTES}. For the stored
   * policy only.
   *
   * @return 0 if it is not such a policy
   */
  long signedEpoch(byte[] wire) {
    if (wire.length > PolicyStore.MAX_STORED_BYTES) {
      return 0;
    }
    try {
      SignedPolicy envelope = CryptoProtoCodec.parseSignedPolicy(wire);
      byte[] bytes = envelope.getPolicy().toByteArray();
      CryptoPolicy message = PolicyContent.parse(bytes);
      if (message.getEpoch() > 0
          && message.getRootProfile() == root.id()
          && root.verify(
              RootPurpose.POLICY,
              bytes,
              CryptoProtoCodec.signatureBlock(envelope.getRootSigsList()))) {
        return message.getEpoch();
      }
      return 0;
    } catch (MalformedCryptoMessageException | PolicyException e) {
      return 0;
    }
  }

  private Verification judge(
      byte[] wire,
      Optional<PolicyContent> effective,
      long unsupportedEpoch,
      EquivocationWatch watch)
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
    if (message.getEpoch() <= unsupportedEpoch) {
      return Verification.of(PolicyDecision.SUPERSEDED);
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
    if (!root.verifyCheapest(RootPurpose.POLICY, bytes, envelope.rootSigs())) {
      return PolicyDecision.BAD_SIGNATURE;
    }
    // reported from here on: a mangled copy sent first must not silence the genuine one
    if (watch.suspect(content.epoch())) {
      if (!root.verify(RootPurpose.POLICY, bytes, envelope.rootSigs())) {
        return PolicyDecision.BAD_SIGNATURE;
      }
      watch.proven(content.epoch());
    }
    return PolicyDecision.EQUIVOCATION;
  }
}
