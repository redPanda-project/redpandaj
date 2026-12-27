package im.redpanda.crypto.suite;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.Signer;
import im.redpanda.crypto.Verifier;
import java.util.Objects;

/**
 * The signature algorithm the node signs and verifies with, under its registry name.
 *
 * <p>Signatures are not part of a suite (SPEC-crypto-agility review finding S1): which algorithms
 * sign is a property of the signer's identity, not of a layer or a session.
 *
 * <p><b>Phase 1 stand-in.</b> This is exactly one algorithm producing raw signatures over the
 * message as given, as protocol 23 does today. It is <em>not</em> a {@link SignatureSet}: there is
 * no {@code SignatureBlock}, and the composite prefix {@code "rp-sig-v1" || ...} of §2.4 is
 * <b>not</b> applied. The signature sets are registered next to it (not yet used, T216) and replace
 * this type with protocol 24.
 *
 * @param name registry name of the signature set this scheme stands in for
 * @param signer the signing half
 * @param verifier the verifying half: same algorithm, public key length and signature length as the
 *     signer (the registry row of the scheme shows the signer's lengths)
 * @param purpose what the scheme is used for
 */
public record SignatureScheme(String name, Signer signer, Verifier verifier, String purpose) {

  public SignatureScheme {
    Objects.requireNonNull(name, "name");
    Objects.requireNonNull(signer, "signer");
    Objects.requireNonNull(verifier, "verifier");
    Objects.requireNonNull(purpose, "purpose");
    if (name.isBlank()) {
      throw new IllegalArgumentException("a signature scheme needs a name");
    }
    if (!signer.algId().equals(verifier.algId())) {
      throw new IllegalArgumentException(
          "signature scheme "
              + name
              + ": signer and verifier belong to different algorithms: "
              + signer.algId()
              + " / "
              + verifier.algId());
    }
    if (signer.publicKeyLength() != verifier.publicKeyLength()
        || signer.signatureLength() != verifier.signatureLength()) {
      throw new IllegalArgumentException(
          "signature scheme "
              + name
              + ": signer and verifier of "
              + signer.algId()
              + " declare different lengths: public key "
              + signer.publicKeyLength()
              + " / "
              + verifier.publicKeyLength()
              + ", signature "
              + signer.signatureLength()
              + " / "
              + verifier.signatureLength());
    }
  }

  /** The one algorithm of this scheme. */
  public AlgId algId() {
    return signer.algId();
  }
}
