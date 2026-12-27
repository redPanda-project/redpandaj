package im.redpanda.crypto.provider.bc;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.Encapsulation;
import im.redpanda.crypto.Kem;
import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.PublicKey;
import java.security.GeneralSecurityException;
import java.security.InvalidKeyException;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.Objects;
import org.bouncycastle.crypto.SecretWithEncapsulation;
import org.bouncycastle.crypto.kems.MLKEMExtractor;
import org.bouncycastle.crypto.kems.MLKEMGenerator;
import org.bouncycastle.crypto.params.MLKEMParameters;
import org.bouncycastle.crypto.params.MLKEMPrivateKeyParameters;
import org.bouncycastle.crypto.params.MLKEMPublicKeyParameters;

/**
 * ML-KEM-1024 (FIPS 203), AlgId {@code 0x0103}.
 *
 * <p><b>Keys.</b> The public key is the 1568-byte encapsulation key {@code ek}. The private key is
 * the 64-byte seed {@code d ‖ z} of FIPS 203 {@code ML-KEM.KeyGen_internal} and nothing else
 * (SPEC-crypto-agility §8.1 "adapters persist only seeds", §8.4): the 3168-byte expanded
 * decapsulation key is re-derived from the seed for every decapsulation and never leaves this
 * class. BouncyCastle tells seed and expanded key apart by length alone, so only the 64-byte seed
 * is ever handed to it as a private key encoding, and only {@link
 * MLKEMPrivateKeyParameters#getSeed()} is ever read back.
 *
 * <p><b>Seed and label.</b> The seed of {@link #deriveKeyPair} is {@code d ‖ z} itself; ML-KEM
 * defines no labelled derivation, so a non-empty label is rejected, as for X25519 and Ed25519.
 *
 * <p><b>Key checks.</b> {@link #publicKey} and {@link #encapsulate} reject an encapsulation key
 * that fails the FIPS 203 §7.2 modulus check (a 12-bit coefficient {@code >= q = 3329}) with {@link
 * InvalidKeyException}. BouncyCastle performs that check in {@link MLKEMPublicKeyParameters}'s
 * constructor and signals it with an unchecked {@link IllegalArgumentException}; it is translated
 * here so that a peer-supplied key cannot raise an unchecked throw on a packet path. The §7.3
 * decapsulation key check does not apply: the expanded key is always derived from the seed here.
 *
 * <p><b>Decapsulation</b> of a modified ciphertext of the right length yields the implicit
 * rejection secret of FIPS 203 (unrelated to the sender's), not an exception; a ciphertext of the
 * wrong length is rejected with {@link GeneralSecurityException}.
 */
final class BcMlKem1024 implements Kem {

  static final AlgId ALG_ID = AlgId.of(0x0103);

  private static final MLKEMParameters PARAMETERS = MLKEMParameters.ml_kem_1024;
  private static final int PUBLIC_KEY_LENGTH = 1568;
  private static final int SEED_LENGTH = 64;
  private static final int CIPHERTEXT_LENGTH = 1568;
  private static final int SECRET_LENGTH = 32;

  private final SecureRandom random;

  BcMlKem1024() {
    this(BcSecureRandom.INSTANCE);
  }

  /**
   * For known-answer tests: key generation draws the 64-byte seed {@code d ‖ z} in one {@code
   * nextBytes} call, encapsulation draws the 32-byte message {@code m} in one call (through
   * BouncyCastle's {@link MLKEMGenerator}). The source must be thread-safe; it is the only field,
   * so the adapter itself stays stateless.
   */
  BcMlKem1024(SecureRandom random) {
    this.random = Objects.requireNonNull(random, "random");
  }

  @Override
  public AlgId algId() {
    return ALG_ID;
  }

  @Override
  public int publicKeyLength() {
    return PUBLIC_KEY_LENGTH;
  }

  @Override
  public int privateKeyLength() {
    return SEED_LENGTH;
  }

  @Override
  public int seedLength() {
    return SEED_LENGTH;
  }

  @Override
  public int ciphertextLength() {
    return CIPHERTEXT_LENGTH;
  }

  @Override
  public int sharedSecretLength() {
    return SECRET_LENGTH;
  }

  @Override
  public KeyPair generateKeyPair() {
    byte[] seed = new byte[SEED_LENGTH];
    random.nextBytes(seed);
    try {
      return keyPair(seed);
    } finally {
      Arrays.fill(seed, (byte) 0);
    }
  }

  @Override
  public KeyPair deriveKeyPair(byte[] seed, byte[] label) {
    Objects.requireNonNull(seed, "seed");
    Objects.requireNonNull(label, "label");
    if (seed.length != SEED_LENGTH) {
      throw new IllegalArgumentException(
          "ML-KEM-1024 seed must be exactly " + SEED_LENGTH + " bytes (d || z)");
    }
    if (label.length != 0) {
      throw new IllegalArgumentException("ML-KEM-1024 defines no labelled key derivation");
    }
    return keyPair(seed);
  }

  @Override
  public PublicKey publicKey(byte[] encoded) throws InvalidKeyException {
    if (encoded == null) {
      throw new InvalidKeyException("ML-KEM-1024 public key is missing");
    }
    checkedPublicKey(encoded);
    return new PublicKey(ALG_ID, encoded);
  }

  @Override
  public Encapsulation encapsulate(PublicKey publicKey) throws InvalidKeyException {
    if (publicKey == null || !ALG_ID.equals(publicKey.algId())) {
      throw new InvalidKeyException("not an ML-KEM-1024 public key");
    }
    MLKEMPublicKeyParameters recipient = checkedPublicKey(publicKey.bytes());
    SecretWithEncapsulation result = new MLKEMGenerator(random).generateEncapsulated(recipient);
    byte[] secret = result.getSecret();
    try {
      return new Encapsulation(result.getEncapsulation(), secret);
    } finally {
      // Not destroy()ed: its checked DestroyFailedException would pull javax.security.auth into
      // the adapters for a best-effort wipe of BouncyCastle's internal copy.
      Arrays.fill(secret, (byte) 0);
    }
  }

  @Override
  public byte[] decapsulate(PrivateKey privateKey, byte[] ciphertext)
      throws GeneralSecurityException {
    if (privateKey == null
        || !ALG_ID.equals(privateKey.algId())
        || privateKey.length() != SEED_LENGTH) {
      throw new InvalidKeyException("not an ML-KEM-1024 private key (64-byte seed d || z)");
    }
    if (ciphertext == null || ciphertext.length != CIPHERTEXT_LENGTH) {
      throw new GeneralSecurityException(
          "ML-KEM-1024 ciphertext must be exactly " + CIPHERTEXT_LENGTH + " bytes");
    }
    byte[] seed = privateKey.bytes();
    try {
      return new MLKEMExtractor(new MLKEMPrivateKeyParameters(PARAMETERS, seed))
          .extractSecret(ciphertext);
    } finally {
      Arrays.fill(seed, (byte) 0);
    }
  }

  /** Length and FIPS 203 §7.2 modulus check, both as {@link InvalidKeyException}. */
  private static MLKEMPublicKeyParameters checkedPublicKey(byte[] encoded)
      throws InvalidKeyException {
    if (encoded.length != PUBLIC_KEY_LENGTH) {
      throw new InvalidKeyException(
          "ML-KEM-1024 public key must be exactly " + PUBLIC_KEY_LENGTH + " bytes");
    }
    try {
      return new MLKEMPublicKeyParameters(PARAMETERS, encoded);
    } catch (IllegalArgumentException e) {
      throw new InvalidKeyException(
          "ML-KEM-1024 public key fails the FIPS 203 encapsulation key check", e);
    }
  }

  /** The seed must be {@link #SEED_LENGTH} bytes: BouncyCastle reads 64 bytes as {@code d ‖ z}. */
  private static KeyPair keyPair(byte[] seed) {
    MLKEMPrivateKeyParameters privateKey = new MLKEMPrivateKeyParameters(PARAMETERS, seed);
    byte[] privateBytes = privateKey.getSeed();
    KeyPair keyPair =
        new KeyPair(
            new PrivateKey(ALG_ID, privateBytes), new PublicKey(ALG_ID, privateKey.getPublicKey()));
    Arrays.fill(privateBytes, (byte) 0);
    return keyPair;
  }
}
