package im.redpanda.crypto.identity;

/**
 * A key bundle whose anchor signatures and proof of work were verified; only {@link BundleVerifier}
 * creates one. It may have expired since: {@link BundleVerifier#find} hands out current ones only.
 * Immutable.
 */
public final class VerifiedBundle {

  private final BundleContent content;
  private final byte[] signedBundle;

  VerifiedBundle(BundleContent content, byte[] signedBundle) {
    this.content = content;
    this.signedBundle = signedBundle;
  }

  public BundleContent content() {
    return content;
  }

  public Fingerprint fingerprint() {
    return content.anchor().fingerprint();
  }

  /** A copy of the {@code SignedKeyBundle} bytes that were verified. */
  public byte[] signedBundle() {
    return signedBundle.clone();
  }
}
