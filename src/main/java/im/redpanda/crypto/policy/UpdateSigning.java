package im.redpanda.crypto.policy;

import im.redpanda.crypto.SignatureBlock;
import im.redpanda.crypto.policy.UpdateStatement.Artifact;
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

  /** A statement and the encoded {@code SignatureBlock} over it. */
  public record Signed(UpdateStatement statement, byte[] signatureBlock) {

    public Signed {
      signatureBlock = signatureBlock.clone();
    }

    /** A copy. */
    @Override
    public byte[] signatureBlock() {
      return signatureBlock.clone();
    }
  }

  /**
   * Signs an update file for the root profile of the keys.
   *
   * @param timestamp Unix milliseconds
   * @param file the content of the file
   * @throws IllegalArgumentException as {@link UpdateStatement#checkFileLength}, before the keys
   *     are used, and as {@link #sign(SuiteRegistry, PolicySigning.RootKeys, UpdateStatement)}
   */
  public static Signed sign(
      SuiteRegistry registry,
      Artifact artifact,
      long timestamp,
      byte[] file,
      PolicySigning.RootKeys rootKeys) {
    UpdateStatement.checkFileLength(file.length);
    UpdateStatement statement =
        new UpdateStatement(
            artifact,
            rootKeys.rootProfile(),
            timestamp,
            UpdateVerifier.updateDigest(registry).hash(file));
    return new Signed(statement, sign(registry, rootKeys, statement));
  }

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
