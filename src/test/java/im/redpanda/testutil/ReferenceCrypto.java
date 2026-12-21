package im.redpanda.testutil;

import java.security.InvalidKeyException;
import org.bouncycastle.crypto.agreement.X25519Agreement;
import org.bouncycastle.crypto.digests.SHA256Digest;
import org.bouncycastle.crypto.generators.HKDFBytesGenerator;
import org.bouncycastle.crypto.params.HKDFParameters;
import org.bouncycastle.crypto.params.X25519PrivateKeyParameters;
import org.bouncycastle.crypto.params.X25519PublicKeyParameters;

/**
 * The key agreement and key derivation of protocol 23, written directly against BouncyCastle.
 *
 * <p>For tests that play the <em>remote</em> peer of a handshake: they derive the session keys on
 * their own, without the crypto ports of the node under test, so that a mistake in the ports or in
 * the node's key schedule does not cancel itself out. Production code never uses this class — the
 * libraries are reached through {@code im.redpanda.crypto.provider.bc} only.
 */
public final class ReferenceCrypto {

  private ReferenceCrypto() {}

  /**
   * Raw X25519 shared secret (32 bytes).
   *
   * @throws InvalidKeyException if the peer's public key is degenerate (RFC 7748 §6.1): the library
   *     fails the agreement for an all-zero output
   */
  public static byte[] x25519(
      X25519PrivateKeyParameters privateKey, X25519PublicKeyParameters publicKey)
      throws InvalidKeyException {
    X25519Agreement agreement = new X25519Agreement();
    agreement.init(privateKey);
    byte[] shared = new byte[agreement.getAgreementSize()];
    try {
      agreement.calculateAgreement(publicKey, shared, 0);
    } catch (IllegalStateException e) {
      throw new InvalidKeyException("X25519 agreement failed: degenerate peer public key", e);
    }
    return shared;
  }

  /** One-shot HKDF-SHA256 (RFC 5869): {@code outLen} bytes from the input key material. */
  public static byte[] hkdfSha256(byte[] ikm, byte[] salt, byte[] info, int outLen) {
    HKDFBytesGenerator hkdf = new HKDFBytesGenerator(new SHA256Digest());
    hkdf.init(new HKDFParameters(ikm, salt, info));
    byte[] out = new byte[outLen];
    hkdf.generateBytes(out, 0, outLen);
    return out;
  }
}
