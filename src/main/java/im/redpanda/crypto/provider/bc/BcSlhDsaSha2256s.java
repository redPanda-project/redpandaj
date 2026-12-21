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
import org.bouncycastle.crypto.params.ParametersWithRandom;
import org.bouncycastle.pqc.crypto.slhdsa.SLHDSAKeyGenerationParameters;
import org.bouncycastle.pqc.crypto.slhdsa.SLHDSAKeyPairGenerator;
import org.bouncycastle.pqc.crypto.slhdsa.SLHDSAParameters;
import org.bouncycastle.pqc.crypto.slhdsa.SLHDSAPrivateKeyParameters;
import org.bouncycastle.pqc.crypto.slhdsa.SLHDSAPublicKeyParameters;
import org.bouncycastle.pqc.crypto.slhdsa.SLHDSASigner;

/**
 * SLH-DSA-SHA2-256s (FIPS 205), pure, empty context, AlgId {@code 0x0210}: 64-byte public keys
 * {@code PK.seed ‖ PK.root}, 29792-byte signatures over the message as given. Domain separation is
 * the caller's prefix (SPEC-crypto-agility §2.4 "Composite signature"), not a FIPS 205 context.
 *
 * <p><b>Keys.</b> The private key is the 96-byte seed {@code SK.seed ‖ SK.prf ‖ PK.seed}, the three
 * inputs of FIPS 205 {@code slh_keygen_internal} (§8.1 "adapters persist only seeds", §8.4). {@code
 * PK.root} (the top of the hypertree) is computed from it anew whenever the key is used and never
 * stored; BouncyCastle's own 128-byte encoding ({@code getEncoded()}) is never read. There is no
 * JCA key specification for SLH-DSA, so the low-level {@link SLHDSAKeyPairGenerator} derives the
 * key.
 *
 * <p><b>Seed and label.</b> The seed of {@link #deriveKeyPair} is the 96-byte private key itself;
 * SLH-DSA defines no labelled derivation, so a non-empty label is rejected.
 *
 * <p><b>Randomized signing.</b> Every signature draws a fresh 32-byte {@code opt_rand} (FIPS 205
 * Algorithm 22) in one {@code nextBytes} call from the adapter's random source; {@link
 * #generateKeyPair} draws the 96-byte seed in one call. The FIPS 205 deterministic variant ({@code
 * opt_rand = PK.seed}) is reached in tests through the package-private constructor.
 *
 * <p><b>Cost.</b> Signing with the "s" parameter set is slow (hundreds of milliseconds and more;
 * key derivation alone builds one XMSS tree of the top layer). Signatures with this algorithm are
 * meant for rare objects (roots, identities), never for a per-packet path.
 */
final class BcSlhDsaSha2256s implements Signer, Verifier {

  static final AlgId ALG_ID = AlgId.of(0x0210);

  private static final SLHDSAParameters PARAMETERS = SLHDSAParameters.sha2_256s;
  private static final int N = 32;
  private static final int PUBLIC_KEY_LENGTH = 2 * N;
  private static final int SEED_LENGTH = 3 * N;
  private static final int SIGNATURE_LENGTH = 29792;

  private final SecureRandom random;

  BcSlhDsaSha2256s() {
    this(BcSecureRandom.INSTANCE);
  }

  /**
   * For known-answer tests: key generation draws the 96-byte seed in one {@code nextBytes} call,
   * signing draws the 32-byte {@code opt_rand} in one call (through BouncyCastle's {@link
   * SLHDSASigner}). The source must be thread-safe; it is the only field, so the adapter itself
   * stays stateless.
   */
  BcSlhDsaSha2256s(SecureRandom random) {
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
          "SLH-DSA-SHA2-256s seed must be exactly "
              + SEED_LENGTH
              + " bytes (SK.seed || SK.prf || PK.seed)");
    }
    if (label.length != 0) {
      throw new IllegalArgumentException("SLH-DSA-SHA2-256s defines no labelled key derivation");
    }
    return keyPair(seed);
  }

  @Override
  public KeyPair keyPairFromPrivate(byte[] encodedPrivateKey) throws InvalidKeyException {
    if (encodedPrivateKey == null || encodedPrivateKey.length != SEED_LENGTH) {
      throw new InvalidKeyException(
          "SLH-DSA-SHA2-256s private key must be exactly "
              + SEED_LENGTH
              + " bytes (SK.seed || SK.prf || PK.seed)");
    }
    return keyPair(encodedPrivateKey);
  }

  /** Every 64-byte string is a syntactically valid public key; only the length is checked. */
  @Override
  public PublicKey publicKey(byte[] encoded) throws InvalidKeyException {
    if (encoded == null || encoded.length != PUBLIC_KEY_LENGTH) {
      throw new InvalidKeyException(
          "SLH-DSA-SHA2-256s public key must be exactly " + PUBLIC_KEY_LENGTH + " bytes");
    }
    return new PublicKey(ALG_ID, encoded);
  }

  @Override
  public byte[] sign(PrivateKey privateKey, byte[] message) throws InvalidKeyException {
    if (privateKey == null
        || !ALG_ID.equals(privateKey.algId())
        || privateKey.length() != SEED_LENGTH) {
      throw new InvalidKeyException(
          "not an SLH-DSA-SHA2-256s private key (96-byte SK.seed || SK.prf || PK.seed)");
    }
    Objects.requireNonNull(message, "message");
    byte[] seed = privateKey.bytes();
    SLHDSAPrivateKeyParameters key;
    try {
      key = expand(seed);
    } finally {
      Arrays.fill(seed, (byte) 0);
    }
    SLHDSASigner signer = new SLHDSASigner();
    signer.init(true, new ParametersWithRandom(key, random));
    return signer.generateSignature(message);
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
      SLHDSASigner verifier = new SLHDSASigner();
      verifier.init(false, new SLHDSAPublicKeyParameters(PARAMETERS, publicKey.bytes()));
      return verifier.verifySignature(message, signature);
    } catch (RuntimeException e) {
      return false;
    }
  }

  /**
   * {@code slh_keygen_internal(SK.seed, SK.prf, PK.seed)}; the generator's random source is not
   * used by this call.
   */
  private SLHDSAPrivateKeyParameters expand(byte[] seed) {
    SLHDSAKeyPairGenerator generator = new SLHDSAKeyPairGenerator();
    generator.init(new SLHDSAKeyGenerationParameters(random, PARAMETERS));
    return (SLHDSAPrivateKeyParameters)
        generator
            .internalGenerateKeyPair(
                Arrays.copyOfRange(seed, 0, N),
                Arrays.copyOfRange(seed, N, 2 * N),
                Arrays.copyOfRange(seed, 2 * N, 3 * N))
            .getPrivate();
  }

  private KeyPair keyPair(byte[] seed) {
    SLHDSAPrivateKeyParameters privateKey = expand(seed);
    return new KeyPair(
        new PrivateKey(ALG_ID, seed), new PublicKey(ALG_ID, privateKey.getEncodedPublicKey()));
  }
}
