package im.redpanda.crypto.provider.bc;

import static im.redpanda.crypto.provider.bc.AcvpVectors.hex;
import static im.redpanda.crypto.provider.bc.AcvpVectors.tcId;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.gson.JsonObject;
import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.SignatureContract;
import im.redpanda.crypto.Signer;
import im.redpanda.crypto.Verifier;
import java.nio.charset.StandardCharsets;
import java.security.InvalidKeyException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.bouncycastle.crypto.CipherParameters;
import org.bouncycastle.crypto.params.ParametersWithContext;
import org.bouncycastle.crypto.params.ParametersWithRandom;
import org.bouncycastle.pqc.crypto.mldsa.MLDSAParameters;
import org.bouncycastle.pqc.crypto.mldsa.MLDSAPrivateKeyParameters;
import org.bouncycastle.pqc.crypto.mldsa.MLDSAPublicKeyParameters;
import org.bouncycastle.pqc.crypto.mldsa.MLDSASigner;
import org.junit.jupiter.api.Test;

/**
 * {@link BcMlDsa87}: the {@link SignatureContract} and the NIST ACVP vectors of FIPS 204 (ML-DSA-87
 * only; sigGen/sigVer only the pure, external-interface groups; {@code vectors/acvp/README.md}).
 *
 * <p>The adapter holds only the 32-byte seed {@code ξ} and signs with an empty context. ACVP keyGen
 * gives the seed and runs through the adapter. ACVP sigGen and sigVer give the expanded signing key
 * {@code sk} and mostly a non-empty context, neither of which the adapter accepts: those cases run
 * through BouncyCastle directly (counted below); every case with an empty context also runs through
 * the adapter's {@code verify}. The adapter's own signing is tied to the NIST data by {@link
 * #adapterSigningEqualsBouncyCastleWithTheNistExpandedKey()}.
 */
class BcMlDsa87Test extends SignatureContract {

  private static final MLDSAParameters ML_DSA_87 = MLDSAParameters.ml_dsa_87;
  private static final String KEY_GEN = "ML-DSA-keyGen-FIPS204-87.json";
  private static final String SIG_GEN = "ML-DSA-sigGen-FIPS204-87.json";
  private static final String SIG_VER = "ML-DSA-sigVer-FIPS204-87.json";
  private static final Map<String, Object> PURE_EXTERNAL =
      Map.of("signatureInterface", "external", "preHash", "pure", "externalMu", false);
  private static final byte[] MESSAGE = "ml-dsa-87 message".getBytes(StandardCharsets.UTF_8);

  private final BcMlDsa87 mlDsa = new BcMlDsa87();

  @Override
  protected Signer signer() {
    return mlDsa;
  }

  @Override
  protected Verifier verifier() {
    return mlDsa;
  }

  @Test
  void declaresTheRegistryRowOfMlDsa87() {
    // SPEC-crypto-agility §2.2: 0x0203, public key 2592 bytes, signature 4627 bytes; the private
    // key is the 32-byte seed (§8.1).
    assertThat(mlDsa.algId()).isEqualTo(AlgId.of(0x0203));
    assertThat(mlDsa.publicKeyLength()).isEqualTo(2592);
    assertThat(mlDsa.privateKeyLength()).isEqualTo(32);
    assertThat(mlDsa.seedLength()).isEqualTo(32);
    assertThat(mlDsa.signatureLength()).isEqualTo(4627);
  }

  // ---------------------------------------------------------------- ACVP keyGen

  /** tgId 3 (10 of 25 cases kept): seed → pk through the adapter, sk through BouncyCastle. */
  @Test
  void acvpKeyGen_derivesTheExpectedPublicKeyFromTheSeed() throws Exception {
    List<JsonObject> tests = AcvpVectors.group(KEY_GEN, "ML-DSA-87", 3, Map.of());
    assertThat(tests).hasSize(10);
    int run = 0;
    for (JsonObject test : tests) {
      String id = "tcId " + tcId(test);
      byte[] seed = hex(test, "seed");

      KeyPair keys = mlDsa.deriveKeyPair(seed, NO_LABEL);

      assertThat(keys.publicKey().bytes()).as(id).isEqualTo(hex(test, "pk"));
      assertThat(keys.privateKey().bytes())
          .as(id + ": the private key is the seed")
          .isEqualTo(seed);
      assertThat(mlDsa.keyPairFromPrivate(seed)).as(id).isEqualTo(keys);
      // The expanded sk is never exposed by the adapter; checked against BouncyCastle's expansion.
      assertThat(expanded(seed)).as(id + " sk").isEqualTo(hex(test, "sk"));
      run++;
    }
    assertThat(run).isEqualTo(10);
  }

  @Test
  void generateKeyPairDrawsTheSeedInOne32ByteDraw() {
    JsonObject test = AcvpVectors.group(KEY_GEN, "ML-DSA-87", 3, Map.of()).get(0);
    FixedDraws random = new FixedDraws(hex(test, "seed"));

    KeyPair keys = new BcMlDsa87(random).generateKeyPair();

    assertThat(random.exhausted()).isTrue();
    assertThat(keys.publicKey().bytes()).isEqualTo(hex(test, "pk"));
    assertThat(keys.privateKey().bytes()).isEqualTo(hex(test, "seed"));
  }

  // ---------------------------------------------------------------- ACVP sigGen

  /**
   * tgId 5, deterministic (4 of 15 cases kept: the one with an empty context and the three with the
   * shortest message and context). All 4 sign through BouncyCastle with the given expanded sk and
   * context; the 1 empty-context signature also verifies through the adapter.
   */
  @Test
  void acvpSigGenDeterministic() throws Exception {
    assertSigGenGroup(5, true, "rnd");
  }

  /**
   * tgId 17, hedged with the given {@code rnd} (4 of 15 cases kept, chosen as for tgId 5). All 4
   * sign through BouncyCastle with sk, context and {@code rnd}; the 1 empty-context signature also
   * verifies through the adapter.
   */
  @Test
  void acvpSigGenHedged() throws Exception {
    assertSigGenGroup(17, false, null);
  }

  private void assertSigGenGroup(int tgId, boolean deterministic, String absentField)
      throws Exception {
    Map<String, Object> properties = new HashMap<>(PURE_EXTERNAL);
    properties.put("deterministic", deterministic);
    List<JsonObject> tests = AcvpVectors.group(SIG_GEN, "ML-DSA-87", tgId, properties);
    assertThat(tests).hasSize(4);
    int bouncyCastle = 0;
    int adapter = 0;
    for (JsonObject test : tests) {
      String id = "tgId " + tgId + " tcId " + tcId(test);
      if (absentField != null) {
        assertThat(test.has(absentField)).as(id).isFalse();
      }
      byte[] rnd = deterministic ? new byte[32] : hex(test, "rnd");
      byte[] message = hex(test, "message");
      byte[] context = hex(test, "context");
      byte[] signature = hex(test, "signature");

      assertThat(bcSign(hex(test, "sk"), context, rnd, message)).as(id).isEqualTo(signature);
      bouncyCastle++;
      if (context.length == 0) {
        assertThat(mlDsa.verify(mlDsa.publicKey(hex(test, "pk")), message, signature))
            .as(id + " through the adapter")
            .isTrue();
        adapter++;
      }
    }
    assertThat(bouncyCastle).isEqualTo(4);
    assertThat(adapter).isEqualTo(1);
  }

  // ---------------------------------------------------------------- ACVP sigVer

  /**
   * tgId 5 (6 of 15 cases kept: the one with an empty context, one valid, four invalid of every
   * kind). The empty-context case (tcId 72, modified signature, expected false) runs through the
   * adapter; the 5 with a context through BouncyCastle.
   */
  @Test
  void acvpSigVer() throws Exception {
    List<JsonObject> tests = AcvpVectors.group(SIG_VER, "ML-DSA-87", 5, PURE_EXTERNAL);
    assertThat(tests).hasSize(6);
    int adapter = 0;
    int bouncyCastle = 0;
    int valid = 0;
    int invalid = 0;
    for (JsonObject test : tests) {
      String id = "tcId " + tcId(test) + " (" + test.get("reason").getAsString() + ")";
      boolean expected = test.get("testPassed").getAsBoolean();
      byte[] pk = hex(test, "pk");
      byte[] message = hex(test, "message");
      byte[] context = hex(test, "context");
      byte[] signature = hex(test, "signature");
      if (context.length == 0) {
        assertThat(mlDsa.verify(mlDsa.publicKey(pk), message, signature))
            .as(id)
            .isEqualTo(expected);
        adapter++;
      } else {
        assertThat(bcVerify(pk, context, message, signature)).as(id).isEqualTo(expected);
        bouncyCastle++;
      }
      if (expected) {
        valid++;
      } else {
        invalid++;
      }
    }
    assertThat(adapter).isEqualTo(1);
    assertThat(bouncyCastle).isEqualTo(5);
    assertThat(valid).isEqualTo(1);
    assertThat(invalid).isEqualTo(5);
  }

  // ---------------------------------------------------------------- adapter signing

  /**
   * The adapter's signature from a NIST keyGen seed equals BouncyCastle's signature with the NIST
   * expanded sk of that seed, deterministic (all-zero rnd) and hedged: the seed-to-key path of the
   * adapter signs with exactly the key FIPS 204 defines. 10 keyGen cases, 2 signatures each.
   */
  @Test
  void adapterSigningEqualsBouncyCastleWithTheNistExpandedKey() throws Exception {
    List<JsonObject> tests = AcvpVectors.group(KEY_GEN, "ML-DSA-87", 3, Map.of());
    int run = 0;
    for (JsonObject test : tests) {
      String id = "tcId " + tcId(test);
      PrivateKey key = mlDsa.deriveKeyPair(hex(test, "seed"), NO_LABEL).privateKey();
      byte[] hedgedRnd = filled(32, tcId(test));

      byte[] deterministic = new BcMlDsa87(new FixedDraws(new byte[32])).sign(key, MESSAGE);
      byte[] hedged = new BcMlDsa87(new FixedDraws(hedgedRnd)).sign(key, MESSAGE);

      assertThat(deterministic)
          .as(id)
          .isEqualTo(bcSign(hex(test, "sk"), new byte[0], new byte[32], MESSAGE))
          .isEqualTo(bcSignWithoutRandom(hex(test, "sk"), MESSAGE));
      assertThat(hedged)
          .as(id)
          .isEqualTo(bcSign(hex(test, "sk"), new byte[0], hedgedRnd, MESSAGE))
          .isNotEqualTo(deterministic);
      run++;
    }
    assertThat(run).isEqualTo(10);
  }

  @Test
  void signingIsHedged_differentRndGivesDifferentSignaturesThatBothVerify() throws Exception {
    KeyPair keys = mlDsa.deriveKeyPair(filled(32, 7), NO_LABEL);

    byte[] first = new BcMlDsa87(new FixedDraws(filled(32, 1))).sign(keys.privateKey(), MESSAGE);
    byte[] second = new BcMlDsa87(new FixedDraws(filled(32, 2))).sign(keys.privateKey(), MESSAGE);
    byte[] again = new BcMlDsa87(new FixedDraws(filled(32, 1))).sign(keys.privateKey(), MESSAGE);

    assertThat(first).isNotEqualTo(second).isEqualTo(again);
    assertThat(mlDsa.verify(keys.publicKey(), MESSAGE, first)).isTrue();
    assertThat(mlDsa.verify(keys.publicKey(), MESSAGE, second)).isTrue();
    // The production adapter does not sign deterministically either.
    assertThat(mlDsa.sign(keys.privateKey(), MESSAGE))
        .isNotEqualTo(mlDsa.sign(keys.privateKey(), MESSAGE));
  }

  @Test
  void everySignatureDrawsExactly32Bytes() throws Exception {
    RecordingRandom random = new RecordingRandom();
    BcMlDsa87 recorded = new BcMlDsa87(random);
    KeyPair keys = recorded.deriveKeyPair(filled(32, 9), NO_LABEL);
    assertThat(random.draws()).isEmpty();

    recorded.sign(keys.privateKey(), MESSAGE);
    recorded.sign(keys.privateKey(), new byte[0]);

    assertThat(random.draws()).containsExactly(32, 32);
    assertThat(
            recorded.verify(keys.publicKey(), MESSAGE, recorded.sign(keys.privateKey(), MESSAGE)))
        .isTrue();
    assertThat(random.draws()).containsExactly(32, 32, 32);
  }

  // ---------------------------------------------------------------- keys and hostile input

  /** BouncyCastle would accept the 4896-byte expanded key; the adapter accepts the seed only. */
  @Test
  void theExpandedKeyIsNoPrivateKeyOfTheAdapter() throws Exception {
    byte[] seed = filled(32, 3);
    byte[] expandedKey = expanded(seed);
    assertThat(expandedKey).hasSize(4896);

    assertThatThrownBy(() -> mlDsa.keyPairFromPrivate(expandedKey))
        .isInstanceOf(InvalidKeyException.class);
    assertThatThrownBy(() -> mlDsa.sign(new PrivateKey(BcMlDsa87.ALG_ID, expandedKey), MESSAGE))
        .isInstanceOf(InvalidKeyException.class);
    assertThatThrownBy(() -> mlDsa.deriveKeyPair(seed, new byte[] {1}))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void verifyIsFalseForHostileInputOfTheRightLength() throws Exception {
    KeyPair keys = mlDsa.generateKeyPair();
    byte[] signature = mlDsa.sign(keys.privateKey(), MESSAGE);
    PublicKey garbageKey = mlDsa.publicKey(filled(2592, 0xff));

    assertThat(mlDsa.verify(keys.publicKey(), MESSAGE, filled(4627, 0))).isFalse();
    assertThat(mlDsa.verify(keys.publicKey(), MESSAGE, filled(4627, 0xff))).isFalse();
    assertThat(mlDsa.verify(garbageKey, MESSAGE, signature)).isFalse();
    assertThat(mlDsa.verify(new PublicKey(BcMlDsa87.ALG_ID, new byte[0]), MESSAGE, signature))
        .isFalse();
    assertThat(mlDsa.verify(keys.publicKey(), MESSAGE, signature)).isTrue();
  }

  // ---------------------------------------------------------------- BouncyCastle directly

  private static byte[] expanded(byte[] seed) {
    return new MLDSAPrivateKeyParameters(ML_DSA_87, seed)
        .getParametersWithFormat(MLDSAPrivateKeyParameters.EXPANDED_KEY)
        .getEncoded();
  }

  private static byte[] bcSign(byte[] expandedKey, byte[] context, byte[] rnd, byte[] message)
      throws Exception {
    FixedDraws random = new FixedDraws(rnd);
    CipherParameters key =
        new ParametersWithRandom(new MLDSAPrivateKeyParameters(ML_DSA_87, expandedKey), random);
    MLDSASigner signer = new MLDSASigner();
    signer.init(true, new ParametersWithContext(key, context));
    signer.update(message, 0, message.length);
    byte[] signature = signer.generateSignature();
    assertThat(random.exhausted()).isTrue();
    return signature;
  }

  /** BouncyCastle without a random source: the FIPS 204 deterministic variant. */
  private static byte[] bcSignWithoutRandom(byte[] expandedKey, byte[] message) throws Exception {
    MLDSASigner signer = new MLDSASigner();
    signer.init(true, new MLDSAPrivateKeyParameters(ML_DSA_87, expandedKey));
    signer.update(message, 0, message.length);
    return signer.generateSignature();
  }

  private static boolean bcVerify(byte[] pk, byte[] context, byte[] message, byte[] signature) {
    MLDSASigner verifier = new MLDSASigner();
    verifier.init(
        false, new ParametersWithContext(new MLDSAPublicKeyParameters(ML_DSA_87, pk), context));
    verifier.update(message, 0, message.length);
    return verifier.verifySignature(signature);
  }
}
