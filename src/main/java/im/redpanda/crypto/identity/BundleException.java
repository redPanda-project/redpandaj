package im.redpanda.crypto.identity;

import java.security.GeneralSecurityException;

/** A key bundle or identity anchor is rejected; {@link #reason()} says why. */
public final class BundleException extends GeneralSecurityException {

  private static final long serialVersionUID = 1L;

  /** Why it is rejected. */
  public enum Reason {
    TOO_LARGE,
    /** Not protobuf, an id beyond 16 bits, or a signature block out of order. */
    MALFORMED,
    /** More {@code anchor_sigs} than the registry allows. */
    ANCHOR_SIG_COUNT,
    /** The {@code identity_tlv} ends inside an entry. */
    ANCHOR_MALFORMED,
    ANCHOR_ORDER,
    ANCHOR_UNKNOWN_ALGORITHM,
    ANCHOR_SET,
    ANCHOR_KEY,
    POW_NONCE,
    SEQ,
    NOT_AFTER,
    SIG_KEY_COUNT,
    SIG_KEY_ORDER,
    SIG_KEY_UNKNOWN_ALGORITHM,
    SIG_KEY,
    KEM_KEY_COUNT,
    KEM_KEY_ORDER,
    KEM_KEY,
    SUITE_COUNT,
    SUITE_DUPLICATE,
    /** These exact bytes failed their signature verification before. */
    KNOWN_BAD,
    /** Not the fingerprint and {@code seq} the caller asked for. */
    UNEXPECTED_REF,
    /**
     * The announced bundle's {@code sig_keys} are not of the algorithms of the peer's signature.
     */
    SIGNATURE_ALGORITHMS,
    /** A bundle with this {@code seq} or a higher one is already known. */
    SEQ_NOT_HIGHER,
    /** Rule (c): the policy does not accept the algorithms of the {@code sig_keys}. */
    SIG_SET,
    EXPIRED,
    NOT_AFTER_TOO_FAR,
    PROOF_OF_WORK,
    /** The anchor signatures are not one of the right length per anchor key. */
    ANCHOR_SIGNATURE_SHAPE,
    ANCHOR_SIGNATURE
  }

  private final Reason reason;

  BundleException(Reason reason) {
    super("key bundle rejected: " + reason);
    this.reason = reason;
  }

  BundleException(Reason reason, Throwable cause) {
    super("key bundle rejected: " + reason, cause);
    this.reason = reason;
  }

  public Reason reason() {
    return reason;
  }
}
