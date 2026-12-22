package im.redpanda.crypto.policy;

import com.google.protobuf.ByteString;
import im.redpanda.crypto.SignatureBlock;
import im.redpanda.crypto.proto.CryptoProtoCodec;
import im.redpanda.crypto.proto.MalformedCryptoMessageException;
import im.redpanda.crypto.proto.SignedPolicy;
import im.redpanda.crypto.suite.SuiteRegistry;

/**
 * The two parts of a {@code SignedPolicy}, not verified and the policy not yet decoded. Immutable.
 */
public final class PolicyEnvelope {

  private final byte[] policy;
  private final SignatureBlock rootSigs;

  private PolicyEnvelope(byte[] policy, SignatureBlock rootSigs) {
    this.policy = policy;
    this.rootSigs = rootSigs;
  }

  /**
   * The wire bytes of a policy and its root signatures, with nothing that is not signed.
   *
   * @throws IllegalArgumentException if a receiver would not split the result
   */
  public static byte[] encode(SuiteRegistry registry, byte[] policy, SignatureBlock rootSigs) {
    byte[] wire =
        SignedPolicy.newBuilder()
            .setPolicy(ByteString.copyFrom(policy))
            .addAllRootSigs(CryptoProtoCodec.signatures(rootSigs))
            .build()
            .toByteArray();
    try {
      decode(registry, wire);
    } catch (PolicyException e) {
      throw new IllegalArgumentException(e.getMessage(), e);
    }
    return wire;
  }

  /** Splits wire bytes from the other side; the size is checked before anything is parsed. */
  public static PolicyEnvelope decode(SuiteRegistry registry, byte[] wire) throws PolicyException {
    if (wire.length > registry.policyLimits().maxSignedPolicyBytes()) {
      throw new PolicyException(PolicyDecision.TOO_LARGE);
    }
    try {
      SignedPolicy message = CryptoProtoCodec.parseSignedPolicy(wire);
      // before any entry is translated; a root profile is a signature set
      if (message.getRootSigsCount() > registry.policyLimits().maxSigSetAlgorithms()) {
        throw new PolicyException(PolicyDecision.MALFORMED);
      }
      return new PolicyEnvelope(
          message.getPolicy().toByteArray(),
          CryptoProtoCodec.signatureBlock(message.getRootSigsList()));
    } catch (MalformedCryptoMessageException e) {
      throw new PolicyException(PolicyDecision.MALFORMED, e);
    }
  }

  /** A copy of the signed bytes. */
  public byte[] policy() {
    return policy.clone();
  }

  public SignatureBlock rootSigs() {
    return rootSigs;
  }
}
