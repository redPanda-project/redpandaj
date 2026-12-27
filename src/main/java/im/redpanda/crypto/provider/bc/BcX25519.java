package im.redpanda.crypto.provider.bc;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.DiffieHellman;
import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.PublicKey;
import java.security.InvalidKeyException;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.Objects;
import org.bouncycastle.crypto.agreement.X25519Agreement;
import org.bouncycastle.crypto.params.X25519PrivateKeyParameters;
import org.bouncycastle.crypto.params.X25519PublicKeyParameters;

/**
 * Raw X25519 Diffie-Hellman (RFC 7748), AlgId {@code 0x0181}.
 *
 * <p>Keys are the 32-byte encodings of RFC 7748. A private key is any 32 bytes; clamping happens
 * inside the scalar multiplication, as the RFC defines it. A public key is any 32 bytes (the top
 * bit is ignored).
 *
 * <p><b>Seed and label.</b> The seed of {@link #deriveKeyPair} is the 32-byte private key itself
 * (the algorithm defines no further expansion), so with an empty label it equals {@link
 * #keyPairFromPrivate}. Phase 1 of MS-CA defines no labelled derivation for X25519: a non-empty
 * label is rejected. A caller that needs a second key from the same seed hashes the seed itself
 * first, which is what the node identity does today ({@code SHA-256(seed)}).
 */
final class BcX25519 implements DiffieHellman {

  static final AlgId ALG_ID = AlgId.of(0x0181);

  private static final int KEY_LENGTH = X25519PrivateKeyParameters.KEY_SIZE;
  private static final int SECRET_LENGTH = X25519PrivateKeyParameters.SECRET_SIZE;

  private final SecureRandom random;

  BcX25519() {
    this(BcSecureRandom.INSTANCE);
  }

  /**
   * For tests that prove key generation draws from the random source exactly as {@code new
   * X25519PrivateKeyParameters(random)} does. The source must be thread-safe; it is the only field,
   * so the adapter itself stays stateless.
   */
  BcX25519(SecureRandom random) {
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
  public int sharedSecretLength() {
    return SECRET_LENGTH;
  }

  @Override
  public KeyPair generateKeyPair() {
    return keyPair(new X25519PrivateKeyParameters(random));
  }

  @Override
  public KeyPair deriveKeyPair(byte[] seed, byte[] label) {
    Objects.requireNonNull(seed, "seed");
    Objects.requireNonNull(label, "label");
    if (seed.length != KEY_LENGTH) {
      throw new IllegalArgumentException("X25519 seed must be exactly " + KEY_LENGTH + " bytes");
    }
    if (label.length != 0) {
      throw new IllegalArgumentException("X25519 defines no labelled key derivation");
    }
    return keyPair(new X25519PrivateKeyParameters(seed, 0));
  }

  @Override
  public KeyPair keyPairFromPrivate(byte[] encodedPrivateKey) throws InvalidKeyException {
    if (encodedPrivateKey == null || encodedPrivateKey.length != KEY_LENGTH) {
      throw new InvalidKeyException("X25519 private key must be exactly " + KEY_LENGTH + " bytes");
    }
    return keyPair(new X25519PrivateKeyParameters(encodedPrivateKey, 0));
  }

  @Override
  public PublicKey publicKey(byte[] encoded) throws InvalidKeyException {
    if (encoded == null || encoded.length != KEY_LENGTH) {
      throw new InvalidKeyException("X25519 public key must be exactly " + KEY_LENGTH + " bytes");
    }
    return new PublicKey(ALG_ID, encoded);
  }

  /**
   * X25519 has small-order points: for those (and for a few other degenerate inputs such as {@code
   * u = 0}, {@code u = 1} or {@code u = p}) the agreement output is all zeroes regardless of our
   * private key, so a peer that sends one can force a shared secret it knows in advance. RFC 7748
   * §6.1 calls checking for this "contributory behaviour" and requires it wherever the output feeds
   * a KDF — which is every caller of this port.
   *
   * <p>Bouncy Castle already fails the agreement for those inputs, but it signals that with an
   * unchecked {@link IllegalStateException}. That would escape the packet-parsing paths, which
   * catch only {@link java.security.GeneralSecurityException} — a remotely triggerable unchecked
   * throw on a reader thread. Translating it (and re-checking the output here, so the guarantee
   * does not depend on the library) turns it into the ordinary "drop this packet" path.
   */
  @Override
  public byte[] agree(PrivateKey privateKey, PublicKey peerPublicKey) throws InvalidKeyException {
    if (privateKey == null
        || !ALG_ID.equals(privateKey.algId())
        || privateKey.length() != KEY_LENGTH) {
      throw new InvalidKeyException("not an X25519 private key");
    }
    if (peerPublicKey == null
        || !ALG_ID.equals(peerPublicKey.algId())
        || peerPublicKey.length() != KEY_LENGTH) {
      throw new InvalidKeyException("not an X25519 public key");
    }
    byte[] privateBytes = privateKey.bytes();
    X25519Agreement agreement = new X25519Agreement();
    agreement.init(new X25519PrivateKeyParameters(privateBytes, 0));
    Arrays.fill(privateBytes, (byte) 0);

    byte[] shared = new byte[agreement.getAgreementSize()];
    try {
      agreement.calculateAgreement(
          new X25519PublicKeyParameters(peerPublicKey.bytes(), 0), shared, 0);
    } catch (IllegalStateException e) {
      throw new InvalidKeyException("X25519 agreement failed: degenerate peer public key", e);
    }
    if (isAllZero(shared)) {
      Arrays.fill(shared, (byte) 0);
      throw new InvalidKeyException("X25519 agreement produced an all-zero shared secret");
    }
    return shared;
  }

  /** Branch-free all-zero check (no early exit, so it leaks nothing about the secret). */
  private static boolean isAllZero(byte[] bytes) {
    int accumulator = 0;
    for (byte b : bytes) {
      accumulator |= b;
    }
    return accumulator == 0;
  }

  private static KeyPair keyPair(X25519PrivateKeyParameters privateKey) {
    byte[] privateBytes = privateKey.getEncoded();
    KeyPair keyPair =
        new KeyPair(
            new PrivateKey(ALG_ID, privateBytes),
            new PublicKey(ALG_ID, privateKey.generatePublicKey().getEncoded()));
    Arrays.fill(privateBytes, (byte) 0);
    return keyPair;
  }
}
