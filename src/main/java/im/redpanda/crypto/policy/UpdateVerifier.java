package im.redpanda.crypto.policy;

import im.redpanda.crypto.Digest;
import im.redpanda.crypto.SignatureBlock;
import im.redpanda.crypto.proto.CryptoProtoCodec;
import im.redpanda.crypto.proto.MalformedCryptoMessageException;
import im.redpanda.crypto.suite.RootPurpose;
import im.redpanda.crypto.suite.SuiteRegistry;
import java.util.Arrays;

/** Judges signed update statements against one trusted root. Immutable. */
public final class UpdateVerifier {

  /**
   * The largest encoded signature block that is looked at. It bounds the cost only: a block of this
   * size does not have the shape of a root profile.
   */
  public static final int MAX_SIGNATURE_BLOCK_BYTES = 64 * 1024;

  private final RootProfile root;
  private final Digest digest;

  private UpdateVerifier(RootProfile root, Digest digest) {
    this.root = root;
    this.digest = digest;
  }

  /**
   * @param registry names the digest of update files
   * @param root the root that signs updates; only its profile is used. A node passes the one of
   *     {@link EmbeddedRoot#forUpdates}, never one that a test or a setting chose
   * @throws IllegalArgumentException if the registry names no such digest of the length a statement
   *     holds
   */
  public static UpdateVerifier of(SuiteRegistry registry, TrustedRoot root) {
    return new UpdateVerifier(root.profile(), updateDigest(registry));
  }

  static Digest updateDigest(SuiteRegistry registry) {
    return registry
        .fixedPurposeDigest("updateDigest")
        .filter(found -> found.length() == UpdateStatement.DIGEST_LENGTH)
        .orElseThrow(() -> new IllegalArgumentException("no digest for update files"));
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
   * <p>The block has to be in canonical form: encoding its entries anew gives the same bytes. An
   * unknown field, a longer varint or another field order is rejected, so a block that is kept or
   * passed on holds the signatures and nothing else.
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
      SignatureBlock block = CryptoProtoCodec.parseSignatureBlock(encodedSignatureBlock);
      if (!Arrays.equals(CryptoProtoCodec.toProto(block).toByteArray(), encodedSignatureBlock)) {
        return false;
      }
      // checks the entries first, then one signature after the other up to the first failure
      return root.verify(RootPurpose.UPDATE, statement.message(), block);
    } catch (MalformedCryptoMessageException e) {
      return false;
    }
  }
}
