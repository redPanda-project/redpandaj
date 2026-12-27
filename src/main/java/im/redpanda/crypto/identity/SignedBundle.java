package im.redpanda.crypto.identity;

import com.google.protobuf.ByteString;
import im.redpanda.crypto.SignatureBlock;
import im.redpanda.crypto.identity.BundleException.Reason;
import im.redpanda.crypto.proto.CryptoProtoCodec;
import im.redpanda.crypto.proto.MalformedCryptoMessageException;
import im.redpanda.crypto.proto.SignedKeyBundle;
import im.redpanda.crypto.suite.SuiteRegistry;

/**
 * The two parts of a {@code SignedKeyBundle} (SPEC-crypto-agility §3.2), not verified and the
 * bundle not yet decoded. Immutable.
 */
public final class SignedBundle {

  /** Signature context of the anchor signatures over the {@code bundle} bytes. */
  public static final String SIGNATURE_CONTEXT = "key bundle";

  private final byte[] bundle;
  private final SignatureBlock anchorSigs;

  private SignedBundle(byte[] bundle, SignatureBlock anchorSigs) {
    this.bundle = bundle;
    this.anchorSigs = anchorSigs;
  }

  /**
   * The wire bytes of a bundle and its anchor signatures.
   *
   * @throws IllegalArgumentException if a receiver would not split the result
   */
  public static byte[] encode(SuiteRegistry registry, byte[] bundle, SignatureBlock anchorSigs) {
    byte[] wire =
        SignedKeyBundle.newBuilder()
            .setBundle(ByteString.copyFrom(bundle))
            .setAnchorSigs(CryptoProtoCodec.toProto(anchorSigs))
            .build()
            .toByteArray();
    try {
      decode(registry, wire);
    } catch (BundleException e) {
      throw new IllegalArgumentException(e.getMessage(), e);
    }
    return wire;
  }

  /** Splits wire bytes from the other side; the size is checked before anything is parsed. */
  public static SignedBundle decode(SuiteRegistry registry, byte[] wire) throws BundleException {
    if (wire.length > registry.bundleLimits().maxSignedBundleBytes()) {
      throw new BundleException(Reason.TOO_LARGE);
    }
    try {
      SignedKeyBundle message = CryptoProtoCodec.parseSignedKeyBundle(wire);
      // before any entry is translated
      if (message.getAnchorSigs().getSigsCount() > registry.bundleLimits().maxAnchorSigs()) {
        throw new BundleException(Reason.ANCHOR_SIG_COUNT);
      }
      return new SignedBundle(
          message.getBundle().toByteArray(), CryptoProtoCodec.fromProto(message.getAnchorSigs()));
    } catch (MalformedCryptoMessageException e) {
      throw new BundleException(Reason.MALFORMED, e);
    }
  }

  /** A copy of the signed bytes. */
  public byte[] bundle() {
    return bundle.clone();
  }

  public SignatureBlock anchorSigs() {
    return anchorSigs;
  }
}
