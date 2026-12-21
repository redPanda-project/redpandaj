package im.redpanda.crypto.provider.bc;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.Encapsulation;
import im.redpanda.crypto.Kem;
import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.PublicKey;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.InvalidKeyException;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.Objects;
import org.bouncycastle.crypto.SecretWithEncapsulation;
import org.bouncycastle.crypto.agreement.X25519Agreement;
import org.bouncycastle.crypto.digests.SHA3Digest;
import org.bouncycastle.crypto.digests.SHAKEDigest;
import org.bouncycastle.crypto.kems.MLKEMExtractor;
import org.bouncycastle.crypto.kems.MLKEMGenerator;
import org.bouncycastle.crypto.params.MLKEMParameters;
import org.bouncycastle.crypto.params.MLKEMPrivateKeyParameters;
import org.bouncycastle.crypto.params.MLKEMPublicKeyParameters;
import org.bouncycastle.crypto.params.X25519PrivateKeyParameters;
import org.bouncycastle.crypto.params.X25519PublicKeyParameters;

/**
 * The named hybrid KEM {@code RP-MLKEM1024-X25519}, AlgId {@code 0x0120} (SPEC-crypto-agility
 * §2.4): an instance of the UG framework of {@code draft-irtf-cfrg-hybrid-kems-12} over ML-KEM-1024
 * (FIPS 203) and raw X25519 (RFC 7748).
 *
 * <pre>
 * Label = ASCII "rp-MLKEM1024-X25519-UG-v1"
 * seed 32 | ek 1600 = ek_M(1568) ‖ ek_X(32) | ct 1600 = ct_M(1568) ‖ ct_X(32) | ss 32
 *
 * DeriveKeyPair(seed): e = SHAKE256(seed, 96)
 *                      (ek_M, dk_M) = ML-KEM-1024.KeyGen_internal(d = e[0:32], z = e[32:64])
 *                      sk_X = e[64:96]; ek_X = X25519(sk_X, base point)
 * Encaps(ek):          (ss_M, ct_M) = ML-KEM-1024.Encaps(ek_M)          [draws m, 32 bytes]
 *                      sk_E random                                      [draws 32 bytes]
 *                      ct_X = X25519(sk_E, base point); ss_X = X25519(sk_E, ek_X)
 * Decaps(seed, ct):    ss_M = ML-KEM-1024.Decaps(dk_M, ct_M); ss_X = X25519(sk_X, ct_X)
 * ss = SHA3-256(ss_M ‖ ss_X ‖ ct_M ‖ ct_X ‖ ek_M ‖ ek_X ‖ Label)
 * </pre>
 *
 * <p>The building blocks are BouncyCastle's directly, as in {@link BcMlKem1024} and {@link
 * BcX25519}; this is one adapter (§8 "a named hybrid KEM is one adapter that implements Kem and
 * uses its building blocks internally"), not a combiner over two ports.
 *
 * <p><b>Keys.</b> The public key is the 1600-byte concatenation {@code ek_M ‖ ek_X}. The private
 * key is the 32-byte seed and nothing else (§2.2, §8.1 "adapters persist only seeds"): {@code dk_M}
 * and {@code sk_X} are re-derived from it for every decapsulation and never leave this class. Only
 * the empty label is accepted by {@link #deriveKeyPair}; the seed expansion is the construction's
 * own.
 *
 * <p><b>Checks.</b> {@link #publicKey} and {@link #encapsulate} reject a key of the wrong length or
 * an {@code ek_M} that fails the FIPS 203 §7.2 modulus check with {@link InvalidKeyException}.
 * {@link #encapsulate} rejects an {@code ek_X} for which {@code ss_X} is all zero (a small-order
 * point: the secret would depend on ML-KEM alone, RFC 7748 §6.1) with {@link InvalidKeyException};
 * {@link #publicKey} does not compute X25519 and accepts such a point, as {@link BcX25519} does.
 * {@link #decapsulate} rejects a {@code ct_X} with an all-zero {@code ss_X} with {@link
 * GeneralSecurityException}. The all-zero check is explicit and branch-free (§8.1), on top of
 * {@link X25519Agreement}'s own check, whose unchecked {@link IllegalStateException} is translated
 * so that no hostile input raises an unchecked throw. A modified {@code ct_M} yields ML-KEM's
 * implicit rejection secret, which then enters {@code ss}.
 */
final class BcMlKem1024X25519 implements Kem {

  static final AlgId ALG_ID = AlgId.of(0x0120);

  /** {@code "rp-MLKEM1024-X25519-UG-v1"}, the last input of the combining hash. */
  private static final byte[] LABEL =
      "rp-MLKEM1024-X25519-UG-v1".getBytes(StandardCharsets.US_ASCII);

  private static final MLKEMParameters ML_KEM = MLKEMParameters.ml_kem_1024;
  private static final int ML_KEM_PUBLIC_KEY_LENGTH = 1568;
  private static final int ML_KEM_CIPHERTEXT_LENGTH = 1568;
  private static final int ML_KEM_SEED_LENGTH = 64;
  private static final int X25519_LENGTH = 32;

  private static final int SEED_LENGTH = 32;
  private static final int EXPANDED_SEED_LENGTH = ML_KEM_SEED_LENGTH + X25519_LENGTH;
  private static final int PUBLIC_KEY_LENGTH = ML_KEM_PUBLIC_KEY_LENGTH + X25519_LENGTH;
  private static final int CIPHERTEXT_LENGTH = ML_KEM_CIPHERTEXT_LENGTH + X25519_LENGTH;
  private static final int SECRET_LENGTH = 32;

  private final SecureRandom random;

  BcMlKem1024X25519() {
    this(BcSecureRandom.INSTANCE);
  }

  /**
   * For known-answer tests: key generation draws the 32-byte seed in one {@code nextBytes} call;
   * encapsulation draws the ML-KEM message {@code m} (32 bytes, through BouncyCastle's {@link
   * MLKEMGenerator}) and then the ephemeral X25519 key {@code sk_E} (32 bytes), in this order (the
   * order of the S1 vectors). The source must be thread-safe; it is the only field, so the adapter
   * itself stays stateless.
   */
  BcMlKem1024X25519(SecureRandom random) {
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
          "RP-MLKEM1024-X25519 seed must be exactly " + SEED_LENGTH + " bytes");
    }
    if (label.length != 0) {
      throw new IllegalArgumentException(
          "RP-MLKEM1024-X25519 defines no labelled key derivation beyond its own seed expansion");
    }
    return keyPair(seed);
  }

  @Override
  public PublicKey publicKey(byte[] encoded) throws InvalidKeyException {
    if (encoded == null) {
      throw new InvalidKeyException("RP-MLKEM1024-X25519 public key is missing");
    }
    checkedMlKemPublicKey(encoded);
    return new PublicKey(ALG_ID, encoded);
  }

  @Override
  public Encapsulation encapsulate(PublicKey publicKey) throws InvalidKeyException {
    if (publicKey == null || !ALG_ID.equals(publicKey.algId())) {
      throw new InvalidKeyException("not an RP-MLKEM1024-X25519 public key");
    }
    byte[] ek = publicKey.bytes();
    MLKEMPublicKeyParameters ekM = checkedMlKemPublicKey(ek);
    byte[] ekX = Arrays.copyOfRange(ek, ML_KEM_PUBLIC_KEY_LENGTH, PUBLIC_KEY_LENGTH);

    // Draw order m, then sk_E: the order of the S1 vectors.
    SecretWithEncapsulation ml = new MLKEMGenerator(random).generateEncapsulated(ekM);
    byte[] ssM = ml.getSecret();
    byte[] ctM = ml.getEncapsulation();
    byte[] skE = new byte[X25519_LENGTH];
    random.nextBytes(skE);
    X25519PrivateKeyParameters ephemeral = new X25519PrivateKeyParameters(skE, 0);
    Arrays.fill(skE, (byte) 0);
    byte[] ctX = ephemeral.generatePublicKey().getEncoded();
    byte[] ssX = null;
    try {
      ssX = x25519(ephemeral, ekX);
      if (ssX == null) {
        throw new InvalidKeyException(
            "RP-MLKEM1024-X25519 recipient X25519 key is degenerate (all-zero shared secret)");
      }
      byte[] ss =
          combine(ssM, ssX, ctM, ctX, Arrays.copyOfRange(ek, 0, ML_KEM_PUBLIC_KEY_LENGTH), ekX);
      return new Encapsulation(concat(ctM, ctX), ss);
    } finally {
      // The SecretWithEncapsulation is not destroy()ed, as in BcMlKem1024.
      Arrays.fill(ssM, (byte) 0);
      if (ssX != null) {
        Arrays.fill(ssX, (byte) 0);
      }
    }
  }

  @Override
  public byte[] decapsulate(PrivateKey privateKey, byte[] ciphertext)
      throws GeneralSecurityException {
    if (privateKey == null
        || !ALG_ID.equals(privateKey.algId())
        || privateKey.length() != SEED_LENGTH) {
      throw new InvalidKeyException("not an RP-MLKEM1024-X25519 private key (32-byte seed)");
    }
    if (ciphertext == null || ciphertext.length != CIPHERTEXT_LENGTH) {
      throw new GeneralSecurityException(
          "RP-MLKEM1024-X25519 ciphertext must be exactly " + CIPHERTEXT_LENGTH + " bytes");
    }
    byte[] seed = privateKey.bytes();
    byte[] e = expand(seed);
    Arrays.fill(seed, (byte) 0);
    byte[] ssM = null;
    byte[] ssX = null;
    try {
      MLKEMPrivateKeyParameters dkM =
          new MLKEMPrivateKeyParameters(ML_KEM, Arrays.copyOfRange(e, 0, ML_KEM_SEED_LENGTH));
      X25519PrivateKeyParameters skX = new X25519PrivateKeyParameters(e, ML_KEM_SEED_LENGTH);
      byte[] ekM = dkM.getPublicKey();
      byte[] ekX = skX.generatePublicKey().getEncoded();
      byte[] ctM = Arrays.copyOfRange(ciphertext, 0, ML_KEM_CIPHERTEXT_LENGTH);
      byte[] ctX = Arrays.copyOfRange(ciphertext, ML_KEM_CIPHERTEXT_LENGTH, CIPHERTEXT_LENGTH);

      ssM = new MLKEMExtractor(dkM).extractSecret(ctM);
      ssX = x25519(skX, ctX);
      if (ssX == null) {
        throw new GeneralSecurityException(
            "RP-MLKEM1024-X25519 ciphertext carries a degenerate X25519 key"
                + " (all-zero shared secret)");
      }
      return combine(ssM, ssX, ctM, ctX, ekM, ekX);
    } finally {
      Arrays.fill(e, (byte) 0);
      if (ssM != null) {
        Arrays.fill(ssM, (byte) 0);
      }
      if (ssX != null) {
        Arrays.fill(ssX, (byte) 0);
      }
    }
  }

  /** {@code e = SHAKE256(seed, 96)}; the seed must be {@link #SEED_LENGTH} bytes. */
  private static byte[] expand(byte[] seed) {
    SHAKEDigest shake = new SHAKEDigest(256);
    shake.update(seed, 0, seed.length);
    byte[] e = new byte[EXPANDED_SEED_LENGTH];
    shake.doFinal(e, 0, EXPANDED_SEED_LENGTH);
    return e;
  }

  private static KeyPair keyPair(byte[] seed) {
    byte[] e = expand(seed);
    try {
      MLKEMPrivateKeyParameters dkM =
          new MLKEMPrivateKeyParameters(ML_KEM, Arrays.copyOfRange(e, 0, ML_KEM_SEED_LENGTH));
      byte[] ekX =
          new X25519PrivateKeyParameters(e, ML_KEM_SEED_LENGTH).generatePublicKey().getEncoded();
      return new KeyPair(
          new PrivateKey(ALG_ID, seed), new PublicKey(ALG_ID, concat(dkM.getPublicKey(), ekX)));
    } finally {
      Arrays.fill(e, (byte) 0);
    }
  }

  /**
   * Length check of the whole key and FIPS 203 §7.2 modulus check of {@code ek_M}, both as {@link
   * InvalidKeyException}. BouncyCastle checks the modulus in {@link MLKEMPublicKeyParameters}'s
   * constructor and signals it with an unchecked {@link IllegalArgumentException}.
   */
  private static MLKEMPublicKeyParameters checkedMlKemPublicKey(byte[] ek)
      throws InvalidKeyException {
    if (ek.length != PUBLIC_KEY_LENGTH) {
      throw new InvalidKeyException(
          "RP-MLKEM1024-X25519 public key must be exactly " + PUBLIC_KEY_LENGTH + " bytes");
    }
    try {
      return new MLKEMPublicKeyParameters(
          ML_KEM, Arrays.copyOfRange(ek, 0, ML_KEM_PUBLIC_KEY_LENGTH));
    } catch (IllegalArgumentException e) {
      throw new InvalidKeyException(
          "RP-MLKEM1024-X25519 public key fails the FIPS 203 encapsulation key check", e);
    }
  }

  /**
   * Raw X25519 of {@code privateKey} and the 32-byte {@code peer}, or {@code null} if the result is
   * all zero (BouncyCastle's own check throws; the output is checked here as well, branch-free, so
   * the guarantee does not depend on the library).
   */
  private static byte[] x25519(X25519PrivateKeyParameters privateKey, byte[] peer) {
    X25519Agreement agreement = new X25519Agreement();
    agreement.init(privateKey);
    byte[] shared = new byte[agreement.getAgreementSize()];
    try {
      agreement.calculateAgreement(new X25519PublicKeyParameters(peer, 0), shared, 0);
    } catch (IllegalStateException e) {
      Arrays.fill(shared, (byte) 0);
      return null;
    }
    int accumulator = 0;
    for (byte b : shared) {
      accumulator |= b;
    }
    return accumulator == 0 ? null : shared;
  }

  /** {@code SHA3-256(ss_M ‖ ss_X ‖ ct_M ‖ ct_X ‖ ek_M ‖ ek_X ‖ Label)}. */
  private static byte[] combine(
      byte[] ssM, byte[] ssX, byte[] ctM, byte[] ctX, byte[] ekM, byte[] ekX) {
    SHA3Digest sha3 = new SHA3Digest(256);
    sha3.update(ssM, 0, ssM.length);
    sha3.update(ssX, 0, ssX.length);
    sha3.update(ctM, 0, ctM.length);
    sha3.update(ctX, 0, ctX.length);
    sha3.update(ekM, 0, ekM.length);
    sha3.update(ekX, 0, ekX.length);
    sha3.update(LABEL, 0, LABEL.length);
    byte[] ss = new byte[SECRET_LENGTH];
    sha3.doFinal(ss, 0);
    return ss;
  }

  private static byte[] concat(byte[] a, byte[] b) {
    return ByteBuffer.allocate(a.length + b.length).put(a).put(b).array();
  }
}
