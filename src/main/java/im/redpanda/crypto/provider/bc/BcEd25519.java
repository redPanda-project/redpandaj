package im.redpanda.crypto.provider.bc;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.Signer;
import im.redpanda.crypto.Verifier;
import java.security.InvalidKeyException;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.Objects;
import org.bouncycastle.crypto.params.Ed25519PrivateKeyParameters;
import org.bouncycastle.crypto.params.Ed25519PublicKeyParameters;
import org.bouncycastle.crypto.signers.Ed25519Signer;

/**
 * Pure Ed25519 (RFC 8032, no prehash, no context), AlgId {@code 0x0201}: deterministic 64-byte
 * signatures over the message as given.
 *
 * <p>Keys are the 32-byte encodings of RFC 8032. The private key is the RFC's 32-byte secret (the
 * "seed" that the algorithm expands with SHA-512), not an expanded scalar.
 *
 * <p><b>Seed and label.</b> Because the Ed25519 private key already is a seed, {@link
 * #deriveKeyPair} with an empty label uses the 32-byte seed as the private key and equals {@link
 * #keyPairFromPrivate}. Phase 1 of MS-CA defines no labelled derivation for Ed25519: a non-empty
 * label is rejected.
 *
 * <p><b>Cost per call.</b> The adapter is stateless: {@link #sign} and {@link #verify} rebuild the
 * Bouncy Castle key object from the handle's bytes on every call. For signing that is one extra
 * base-point multiplication per signature compared with a caller that keeps an {@code
 * Ed25519PrivateKeyParameters} (which caches its public key after the first signature); for
 * verification the public key is decoded and validated again each time. Signing is not on a
 * per-packet path today (DHT records, mailbox announcements, update signatures), so this is
 * accepted. If that changes, a cache of the key objects belongs here, inside the adapter — not in
 * the ports and not in the callers.
 */
final class BcEd25519 implements Signer, Verifier {

  static final AlgId ALG_ID = AlgId.of(0x0201);

  private static final int KEY_LENGTH = Ed25519PrivateKeyParameters.KEY_SIZE;
  private static final int SIGNATURE_LENGTH = Ed25519PrivateKeyParameters.SIGNATURE_SIZE;

  private final SecureRandom random;

  BcEd25519() {
    this(BcSecureRandom.INSTANCE);
  }

  /**
   * For tests that prove key generation draws from the random source exactly as {@code new
   * Ed25519PrivateKeyParameters(random)} does. The source must be thread-safe; it is the only
   * field, so the adapter itself stays stateless.
   */
  BcEd25519(SecureRandom random) {
    this.random = Objects.requireNonNull(random, "random");
  }

  @Override
  public AlgId algId() {
    return ALG_ID;
  }

  @Override
  public int publicKeyLength() {
    return KEY_LENGTH;
  }

  @Override
  public int privateKeyLength() {
    return KEY_LENGTH;
  }

  @Override
  public int seedLength() {
    return KEY_LENGTH;
  }

  @Override
  public int signatureLength() {
    return SIGNATURE_LENGTH;
  }

  @Override
  public KeyPair generateKeyPair() {
    return keyPair(new Ed25519PrivateKeyParameters(random));
  }

  @Override
  public KeyPair deriveKeyPair(byte[] seed, byte[] label) {
    Objects.requireNonNull(seed, "seed");
    Objects.requireNonNull(label, "label");
    if (seed.length != KEY_LENGTH) {
      throw new IllegalArgumentException("Ed25519 seed must be exactly " + KEY_LENGTH + " bytes");
    }
    if (label.length != 0) {
      throw new IllegalArgumentException("Ed25519 defines no labelled key derivation");
    }
    return keyPair(new Ed25519PrivateKeyParameters(seed, 0));
  }

  @Override
  public KeyPair keyPairFromPrivate(byte[] encodedPrivateKey) throws InvalidKeyException {
    if (encodedPrivateKey == null || encodedPrivateKey.length != KEY_LENGTH) {
      throw new InvalidKeyException("Ed25519 private key must be exactly " + KEY_LENGTH + " bytes");
    }
    return keyPair(new Ed25519PrivateKeyParameters(encodedPrivateKey, 0));
  }

  /**
   * Checks the encoding the way Bouncy Castle does when it builds the key object: 32 bytes that
   * decode to a point on the curve.
   */
  @Override
  public PublicKey publicKey(byte[] encoded) throws InvalidKeyException {
    if (encoded == null || encoded.length != KEY_LENGTH) {
      throw new InvalidKeyException("Ed25519 public key must be exactly " + KEY_LENGTH + " bytes");
    }
    try {
      new Ed25519PublicKeyParameters(encoded, 0);
    } catch (RuntimeException e) {
      throw new InvalidKeyException("not a valid Ed25519 public key encoding", e);
    }
    return new PublicKey(ALG_ID, encoded);
  }

  @Override
  public byte[] sign(PrivateKey privateKey, byte[] message) throws InvalidKeyException {
    if (privateKey == null
        || !ALG_ID.equals(privateKey.algId())
        || privateKey.length() != KEY_LENGTH) {
      throw new InvalidKeyException("not an Ed25519 private key");
    }
    byte[] privateBytes = privateKey.bytes();
    Ed25519Signer signer = new Ed25519Signer();
    signer.init(true, new Ed25519PrivateKeyParameters(privateBytes, 0));
    Arrays.fill(privateBytes, (byte) 0);
    signer.update(message, 0, message.length);
    return signer.generateSignature();
  }

  @Override
  public boolean verify(PublicKey publicKey, byte[] message, byte[] signature) {
    if (publicKey == null
        || !ALG_ID.equals(publicKey.algId())
        || publicKey.length() != KEY_LENGTH
        || signature == null
        || signature.length != SIGNATURE_LENGTH) {
      return false;
    }
    try {
      Ed25519Signer signer = new Ed25519Signer();
      signer.init(false, new Ed25519PublicKeyParameters(publicKey.bytes(), 0));
      signer.update(message, 0, message.length);
      return signer.verifySignature(signature);
    } catch (RuntimeException e) {
      return false;
    }
  }

  private static KeyPair keyPair(Ed25519PrivateKeyParameters privateKey) {
    byte[] privateBytes = privateKey.getEncoded();
    KeyPair keyPair =
        new KeyPair(
            new PrivateKey(ALG_ID, privateBytes),
            new PublicKey(ALG_ID, privateKey.generatePublicKey().getEncoded()));
    Arrays.fill(privateBytes, (byte) 0);
    return keyPair;
  }
}
