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
import org.bouncycastle.crypto.CryptoException;
import org.bouncycastle.crypto.params.ParametersWithRandom;
import org.bouncycastle.pqc.crypto.mldsa.MLDSAParameters;
import org.bouncycastle.pqc.crypto.mldsa.MLDSAPrivateKeyParameters;
import org.bouncycastle.pqc.crypto.mldsa.MLDSAPublicKeyParameters;
import org.bouncycastle.pqc.crypto.mldsa.MLDSASigner;

/**
 * ML-DSA-87 (FIPS 204), pure, empty context, AlgId {@code 0x0203}: 2592-byte public keys, 4627-byte
 * signatures over the message as given. Domain separation is the caller's prefix
 * (SPEC-crypto-agility §2.4 "Composite signature"), not a FIPS 204 context.
 *
 * <p><b>Keys.</b> The private key is the 32-byte seed {@code ξ} of FIPS 204 {@code
 * ML-DSA.KeyGen_internal} and nothing else (§8.1 "adapters persist only seeds", §8.4): the
 * 4896-byte expanded signing key is re-derived from the seed for every signature and never leaves
 * this class. BouncyCastle tells seed and expanded key apart by length alone, so only the 32-byte
 * seed is ever handed to it as a private key encoding, and only {@link
 * MLDSAPrivateKeyParameters#getSeed()} is ever read back ({@code getEncoded()} would return the
 * expanded key).
 *
 * <p><b>Seed and label.</b> The seed of {@link #deriveKeyPair} is {@code ξ} itself; ML-DSA defines
 * no labelled derivation, so a non-empty label is rejected, as for Ed25519.
 *
 * <p><b>Hedged signing.</b> Every signature draws a fresh 32-byte {@code rnd} (FIPS 204 Algorithm
 * 2) in one {@code nextBytes} call from the adapter's random source. An all-zero {@code rnd} is the
 * FIPS 204 deterministic variant; tests use the package-private constructor for it.
 *
 * <p><b>Public keys.</b> Every 2592-byte string is a syntactically valid ML-DSA-87 public key
 * ({@code ρ} and the packed 10-bit {@code t1}); {@link #publicKey} checks the length only.
 */
final class BcMlDsa87 implements Signer, Verifier {

  static final AlgId ALG_ID = AlgId.of(0x0203);

  private static final MLDSAParameters PARAMETERS = MLDSAParameters.ml_dsa_87;
  private static final int PUBLIC_KEY_LENGTH = 2592;
  private static final int SEED_LENGTH = 32;
  private static final int SIGNATURE_LENGTH = 4627;

  private final SecureRandom random;

  BcMlDsa87() {
    this(BcSecureRandom.INSTANCE);
  }

  /**
   * For known-answer tests: key generation draws the 32-byte seed {@code ξ} in one {@code
   * nextBytes} call, signing draws the 32-byte {@code rnd} in one call (through BouncyCastle's
   * {@link MLDSASigner}). The source must be thread-safe; it is the only field, so the adapter
   * itself stays stateless.
   */
  BcMlDsa87(SecureRandom random) {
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
  public int signatureLength() {
    return SIGNATURE_LENGTH;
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
          "ML-DSA-87 seed must be exactly " + SEED_LENGTH + " bytes (xi)");
    }
    if (label.length != 0) {
      throw new IllegalArgumentException("ML-DSA-87 defines no labelled key derivation");
    }
    return keyPair(seed);
  }

  @Override
  public KeyPair keyPairFromPrivate(byte[] encodedPrivateKey) throws InvalidKeyException {
    if (encodedPrivateKey == null || encodedPrivateKey.length != SEED_LENGTH) {
      throw new InvalidKeyException(
          "ML-DSA-87 private key must be exactly " + SEED_LENGTH + " bytes (the seed xi)");
    }
    return keyPair(encodedPrivateKey);
  }

  @Override
  public PublicKey publicKey(byte[] encoded) throws InvalidKeyException {
    if (encoded == null || encoded.length != PUBLIC_KEY_LENGTH) {
      throw new InvalidKeyException(
          "ML-DSA-87 public key must be exactly " + PUBLIC_KEY_LENGTH + " bytes");
    }
    try {
      new MLDSAPublicKeyParameters(PARAMETERS, encoded);
    } catch (RuntimeException e) {
      throw new InvalidKeyException("not a valid ML-DSA-87 public key encoding", e);
    }
    return new PublicKey(ALG_ID, encoded);
  }

  @Override
  public byte[] sign(PrivateKey privateKey, byte[] message) throws InvalidKeyException {
    if (privateKey == null
        || !ALG_ID.equals(privateKey.algId())
        || privateKey.length() != SEED_LENGTH) {
      throw new InvalidKeyException("not an ML-DSA-87 private key (32-byte seed xi)");
    }
    Objects.requireNonNull(message, "message");
    // BouncyCastle keeps the array it is handed by reference as the key's seed (MLDSAEngine
    // returns it as sk[7], MLDSAPrivateKeyParameters stores it uncopied), so it gets a copy of its
    // own that lives as long as its key object; only the adapter's own copy is zeroed. Zeroing the
    // array BouncyCastle holds would leave its key object with xi = 0 (step 07 review, finding 2).
    byte[] seed = privateKey.bytes();
    MLDSAPrivateKeyParameters key;
    try {
      key = new MLDSAPrivateKeyParameters(PARAMETERS, seed.clone());
    } finally {
      Arrays.fill(seed, (byte) 0);
    }
    MLDSASigner signer = new MLDSASigner();
    signer.init(true, new ParametersWithRandom(key, random));
    signer.update(message, 0, message.length);
    try {
      return signer.generateSignature();
    } catch (CryptoException e) {
      // MLDSASigner declares it but does not throw it for a well-formed key.
      throw new IllegalStateException("ML-DSA-87 signing failed", e);
    }
  }

  @Override
  public boolean verify(PublicKey publicKey, byte[] message, byte[] signature) {
    if (publicKey == null
        || !ALG_ID.equals(publicKey.algId())
        || publicKey.length() != PUBLIC_KEY_LENGTH
        || message == null
        || signature == null
        || signature.length != SIGNATURE_LENGTH) {
      return false;
    }
    try {
      MLDSASigner verifier = new MLDSASigner();
      verifier.init(false, new MLDSAPublicKeyParameters(PARAMETERS, publicKey.bytes()));
      verifier.update(message, 0, message.length);
      return verifier.verifySignature(signature);
    } catch (RuntimeException e) {
      return false;
    }
  }

  /** The seed must be {@link #SEED_LENGTH} bytes: BouncyCastle reads 32 bytes as {@code ξ}. */
  private static KeyPair keyPair(byte[] seed) {
    MLDSAPrivateKeyParameters privateKey = new MLDSAPrivateKeyParameters(PARAMETERS, seed);
    byte[] privateBytes = privateKey.getSeed();
    KeyPair keyPair =
        new KeyPair(
            new PrivateKey(ALG_ID, privateBytes), new PublicKey(ALG_ID, privateKey.getPublicKey()));
    Arrays.fill(privateBytes, (byte) 0);
    return keyPair;
  }
}
