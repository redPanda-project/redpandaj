package im.redpanda.crypto.policy;

import im.redpanda.crypto.SignatureBlock;
import im.redpanda.crypto.proto.CryptoProtoCodec;
import im.redpanda.crypto.suite.RootPurpose;
import im.redpanda.crypto.suite.SuiteRegistry;
import java.security.InvalidKeyException;

/**
 * What the signing tool does with root keys for an update. The keys are checked as for a policy
 * ({@link PolicySigning}). No message or exception of this class carries key material.
 */
public final class UpdateSigning {

  private UpdateSigning() {}

  /**
   * Signs a statement and verifies the result with the public keys.
   *
   * @return the encoded {@code SignatureBlock}
   * @throws IllegalArgumentException if the keys are refused, the statement names another root
   *     profile than theirs, or the result does not verify
   */
  public static byte[] sign(
      SuiteRegistry registry, PolicySigning.RootKeys rootKeys, UpdateStatement statement) {
    PolicySigning.Loaded keys = PolicySigning.load(registry, rootKeys);
    if (statement.rootProfile() != keys.root().id()) {
      throw new IllegalArgumentException(
          "the statement is for root profile "
              + statement.rootProfile()
              + ", the keys are of "
              + keys.root().id());
    }
    byte[] message = statement.message();
    SignatureBlock block;
    try {
      block = keys.algorithms().sign(keys.secret(), RootPurpose.UPDATE, message);
    } catch (InvalidKeyException | RuntimeException e) {
      throw new IllegalArgumentException("a private key was refused while signing");
    }
    if (!keys.root().verify(RootPurpose.UPDATE, message, block)) {
      throw new IllegalArgumentException("the new signatures do not verify; nothing was signed");
    }
    return CryptoProtoCodec.toProto(block).toByteArray();
  }
}
