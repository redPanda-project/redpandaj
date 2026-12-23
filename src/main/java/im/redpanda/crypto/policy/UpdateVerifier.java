package im.redpanda.crypto.policy;

import im.redpanda.crypto.Digest;
import im.redpanda.crypto.proto.CryptoProtoCodec;
import im.redpanda.crypto.proto.MalformedCryptoMessageException;
import im.redpanda.crypto.suite.RootPurpose;
import im.redpanda.crypto.suite.SuiteRegistry;

/** Judges signed update statements against one trusted root. Immutable. */
public final class UpdateVerifier {

  /** The largest encoded signature block that is looked at. */
  public static final int MAX_SIGNATURE_BLOCK_BYTES = 64 * 1024;

  private final RootProfile root;
  private final Digest digest;

  private UpdateVerifier(RootProfile root, Digest digest) {
    this.root = root;
    this.digest = digest;
  }

  /**
   * @param registry names the digest of update files
   * @param root the root that signs updates; only its profile is used
   * @throws IllegalArgumentException if the registry names no such digest of the length a statement
   *     holds
   */
  public static UpdateVerifier of(SuiteRegistry registry, TrustedRoot root) {
    Digest digest =
        registry
            .fixedPurposeDigest("updateDigest")
            .filter(found -> found.length() == UpdateStatement.DIGEST_LENGTH)
            .orElseThrow(() -> new IllegalArgumentException("no digest for update files"));
    return new UpdateVerifier(root.profile(), digest);
  }

  /** The id of the root profile, the only one whose statements can verify. */
  public int rootProfile() {
    return root.id();
  }

  /** The digest of an update file, as a statement holds it. */
  public byte[] digest(byte[] file) {
    return digest.hash(file);
  }

  /**
   * Whether the statement names this root's profile and every signature of the profile is in the
   * block and verifies, the cheapest first. Any other input yields {@code false}.
   *
   * <p>The block is read as that of a signed policy: protobuf fields that are not known are
   * skipped. They are not signed, so whoever keeps or passes on a block has bytes here that may
   * carry more than the signatures.
   *
   * @param encodedSignatureBlock a {@code SignatureBlock} of {@code crypto.proto}
   */
  public boolean verify(UpdateStatement statement, byte[] encodedSignatureBlock) {
    if (statement == null
        || statement.rootProfile() != root.id()
        || encodedSignatureBlock == null
        || encodedSignatureBlock.length > MAX_SIGNATURE_BLOCK_BYTES) {
      return false;
    }
    try {
      // checks the form first, then one signature after the other up to the first failure
      return root.verify(
          RootPurpose.UPDATE,
          statement.message(),
          CryptoProtoCodec.parseSignatureBlock(encodedSignatureBlock));
    } catch (MalformedCryptoMessageException e) {
      return false;
    }
  }
}
