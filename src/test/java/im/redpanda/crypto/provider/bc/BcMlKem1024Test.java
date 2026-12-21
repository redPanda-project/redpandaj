package im.redpanda.crypto.provider.bc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import im.redpanda.crypto.Encapsulation;
import im.redpanda.crypto.Kem;
import im.redpanda.crypto.KemContract;
import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.PublicKey;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.InvalidKeyException;
import java.security.SecureRandom;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.HexFormat;
import java.util.List;
import org.bouncycastle.crypto.kems.MLKEMExtractor;
import org.bouncycastle.crypto.params.MLKEMParameters;
import org.bouncycastle.crypto.params.MLKEMPrivateKeyParameters;
import org.junit.jupiter.api.Test;

/**
 * {@link BcMlKem1024}: the {@link KemContract}, the NIST ACVP vectors of FIPS 203 (ML-KEM-1024
 * groups only, {@code vectors/acvp/README.md}), the Wycheproof seed-based and encapsulation
 * ML-KEM-1024 vectors, and the FIPS 203 §7.2 modulus check.
 *
 * <p>The adapter holds only the 64-byte seed {@code d ‖ z}. ACVP groups that give the expanded
 * decapsulation key {@code dk} but no seed (decapsulation, decapsulation key check) are run through
 * BouncyCastle directly, which shows what the library does; the adapter's own decapsulation is
 * tested with the seed-based Wycheproof file and the contract's known answers.
 */
class BcMlKem1024Test extends KemContract {

  private static final HexFormat HEX = HexFormat.of();
  private static final MLKEMParameters ML_KEM_1024 = MLKEMParameters.ml_kem_1024;

  private final BcMlKem1024 kem = new BcMlKem1024();

  @Override
  protected Kem kem() {
    return kem;
  }

  /**
   * The ten Wycheproof "official round 3 seeds" vectors (FIPS 203 source): seed {@code d ‖ z},
   * ciphertext and shared secret, computed outside this code base.
   */
  @Override
  protected List<KnownAnswer> knownAnswers() {
    List<KnownAnswer> answers = new ArrayList<>();
    for (JsonObject test : wycheproofTests()) {
      if (test.has("comment")
          && test.get("comment")
              .getAsString()
              .matches("Test vector based on official round 3 seeds [0-9]")) {
        answers.add(new KnownAnswer(hex(test, "seed"), NO_LABEL, hex(test, "c"), hex(test, "K")));
      }
    }
    assertThat(answers).hasSize(10);
    return answers;
  }

  /** ML-KEM has no Diffie-Hellman part, so no recipient key makes the secret public. */
  @Override
  protected List<byte[]> degenerateRecipientKeys() {
    return List.of();
  }

  // ---------------------------------------------------------------- ACVP keyGen

  @Test
  void acvpKeyGen_derivesTheExpectedEncapsulationKeyFromTheSeed() {
    List<JsonObject> tests = acvpGroup("ML-KEM-keyGen-FIPS203-1024.json", 3, null);
    assertThat(tests).hasSize(25);
    int run = 0;
    for (JsonObject test : tests) {
      byte[] seed = concat(hex(test, "d"), hex(test, "z"));

      KeyPair keys = kem.deriveKeyPair(seed, NO_LABEL);

      String id = "tcId " + test.get("tcId").getAsInt();
      assertThat(keys.publicKey().bytes()).as(id).isEqualTo(hex(test, "ek"));
      assertThat(keys.privateKey().bytes()).as(id + ": the private key is d || z").isEqualTo(seed);
      // dk is never exposed by the adapter; checked here against BouncyCastle's expansion.
      assertThat(
              new MLKEMPrivateKeyParameters(ML_KEM_1024, seed)
                  .withPreferredFormat(MLKEMPrivateKeyParameters.EXPANDED_KEY)
                  .getEncoded())
          .as(id + " dk")
          .isEqualTo(hex(test, "dk"));
      run++;
    }
    assertThat(run).isEqualTo(25);
  }

  @Test
  void generateKeyPairDrawsTheSeedInOne64ByteDraw() {
    List<JsonObject> tests = acvpGroup("ML-KEM-keyGen-FIPS203-1024.json", 3, null);
    JsonObject test = tests.get(0);
    byte[] seed = concat(hex(test, "d"), hex(test, "z"));
    FixedDraws random = new FixedDraws(seed);

    KeyPair keys = new BcMlKem1024(random).generateKeyPair();

    assertThat(random.exhausted()).isTrue();
    assertThat(keys.publicKey().bytes()).isEqualTo(hex(test, "ek"));
    assertThat(keys.privateKey().bytes()).isEqualTo(seed);
  }

  // ---------------------------------------------------------------- ACVP encapDecap

  @Test
  void acvpEncapsulation_withTheGivenMessageYieldsCiphertextAndSecret() throws Exception {
    List<JsonObject> tests = acvpGroup("ML-KEM-encapDecap-FIPS203-1024.json", 3, "encapsulation");
    assertThat(tests).hasSize(25);
    int run = 0;
    for (JsonObject test : tests) {
      String id = "tcId " + test.get("tcId").getAsInt();
      FixedDraws random = new FixedDraws(hex(test, "m"));
      BcMlKem1024 deterministic = new BcMlKem1024(random);

      Encapsulation encapsulation =
          deterministic.encapsulate(deterministic.publicKey(hex(test, "ek")));

      assertThat(random.exhausted()).as(id + ": m drawn in one 32-byte draw").isTrue();
      assertThat(encapsulation.ciphertext()).as(id + " c").isEqualTo(hex(test, "c"));
      assertThat(encapsulation.sharedSecret()).as(id + " k").isEqualTo(hex(test, "k"));
      // The group gives dk, not the seed: decapsulation checked through BouncyCastle.
      assertThat(bcDecapsulate(hex(test, "dk"), hex(test, "c")))
          .as(id + " decap")
          .isEqualTo(hex(test, "k"));
      run++;
    }
    assertThat(run).isEqualTo(25);
  }

  /**
   * The decapsulation group gives the expanded {@code dk} only, which the adapter never accepts:
   * all 10 cases (5 valid, 5 modified ciphertexts with their implicit-rejection secret) run through
   * BouncyCastle directly; 0 through the adapter.
   */
  @Test
  void acvpDecapsulation_throughBouncyCastleWithTheExpandedKey() throws Exception {
    List<JsonObject> tests = acvpGroup("ML-KEM-encapDecap-FIPS203-1024.json", 6, "decapsulation");
    assertThat(tests).hasSize(10);
    int valid = 0;
    int modified = 0;
    for (JsonObject test : tests) {
      String id = "tcId " + test.get("tcId").getAsInt();
      assertThat(bcDecapsulate(hex(test, "dk"), hex(test, "c"))).as(id).isEqualTo(hex(test, "k"));
      if (test.get("testPassed").getAsBoolean()) {
        valid++;
      } else {
        modified++;
      }
    }
    assertThat(valid).isEqualTo(5);
    assertThat(modified).isEqualTo(5);
  }

  /**
   * FIPS 203 §7.3 (hash check of {@code dk}): not reachable through the adapter, which derives dk
   * from the seed. All 10 cases run against BouncyCastle's expanded-key constructor.
   */
  @Test
  void acvpDecapsulationKeyCheck_throughBouncyCastle() {
    List<JsonObject> tests =
        acvpGroup("ML-KEM-encapDecap-FIPS203-1024.json", 11, "decapsulationKeyCheck");
    assertThat(tests).hasSize(10);
    int accepted = 0;
    int rejected = 0;
    for (JsonObject test : tests) {
      String id = "tcId " + test.get("tcId").getAsInt();
      byte[] dk = hex(test, "dk");
      if (test.get("testPassed").getAsBoolean()) {
        new MLKEMPrivateKeyParameters(ML_KEM_1024, dk);
        accepted++;
      } else {
        assertThatThrownBy(() -> new MLKEMPrivateKeyParameters(ML_KEM_1024, dk))
            .as(id)
            .isInstanceOf(IllegalArgumentException.class);
        rejected++;
      }
    }
    assertThat(accepted).isEqualTo(5);
    assertThat(rejected).isEqualTo(5);
  }

  /** FIPS 203 §7.2 through the adapter: publicKey() and encapsulate() both. */
  @Test
  void acvpEncapsulationKeyCheck_throughTheAdapter() throws Exception {
    List<JsonObject> tests =
        acvpGroup("ML-KEM-encapDecap-FIPS203-1024.json", 12, "encapsulationKeyCheck");
    assertThat(tests).hasSize(10);
    int accepted = 0;
    int rejected = 0;
    for (JsonObject test : tests) {
      String id = "tcId " + test.get("tcId").getAsInt();
      byte[] ek = hex(test, "ek");
      PublicKey handle = new PublicKey(BcMlKem1024.ALG_ID, ek);
      if (test.get("testPassed").getAsBoolean()) {
        assertThat(kem.publicKey(ek)).as(id).isEqualTo(handle);
        assertThat(kem.encapsulate(handle).ciphertext()).as(id).hasSize(1568);
        accepted++;
      } else {
        assertThatThrownBy(() -> kem.publicKey(ek)).as(id).isInstanceOf(InvalidKeyException.class);
        assertThatThrownBy(() -> kem.encapsulate(handle))
            .as(id)
            .isInstanceOf(InvalidKeyException.class);
        rejected++;
      }
    }
    assertThat(accepted).isEqualTo(5);
    assertThat(rejected).isEqualTo(5);
  }

  // ---------------------------------------------------------------- Wycheproof (seed-based)

  /**
   * All 202 cases of Wycheproof {@code mlkem_1024_test.json} through the adapter: "valid" cases
   * (including modified ciphertexts, whose expected K is the implicit-rejection secret) must
   * decapsulate to K; "invalid" ones have a seed or ciphertext of the wrong length and must be
   * rejected.
   */
  @Test
  void wycheproof_decapsulatesFromTheSeed() throws Exception {
    List<JsonObject> tests = wycheproofTests();
    assertThat(tests).hasSize(202);
    int valid = 0;
    int badSeed = 0;
    int badCiphertext = 0;
    for (JsonObject test : tests) {
      String id = "tcId " + test.get("tcId").getAsInt();
      byte[] seed = hex(test, "seed");
      byte[] c = hex(test, "c");
      if (seed.length != 64) {
        assertThat(test.get("result").getAsString()).as(id).isEqualTo("invalid");
        assertThatThrownBy(() -> kem.deriveKeyPair(seed, NO_LABEL))
            .as(id)
            .isInstanceOf(IllegalArgumentException.class);
        badSeed++;
        continue;
      }
      KeyPair keys = kem.deriveKeyPair(seed, NO_LABEL);
      assertThat(keys.publicKey().bytes()).as(id + " ek").isEqualTo(hex(test, "ek"));
      if (c.length != 1568) {
        assertThat(test.get("result").getAsString()).as(id).isEqualTo("invalid");
        assertThatThrownBy(() -> kem.decapsulate(keys.privateKey(), c))
            .as(id)
            .isInstanceOf(GeneralSecurityException.class);
        badCiphertext++;
        continue;
      }
      assertThat(test.get("result").getAsString()).as(id).isEqualTo("valid");
      assertThat(kem.decapsulate(keys.privateKey(), c)).as(id).isEqualTo(hex(test, "K"));
      valid++;
    }
    assertThat(valid).isEqualTo(162);
    assertThat(badSeed).isEqualTo(20);
    assertThat(badCiphertext).isEqualTo(20);
  }

  // ---------------------------------------------------------------- Wycheproof (encapsulation)

  /**
   * All 269 cases of Wycheproof {@code mlkem_1024_encaps_test.json} through the adapter. "valid"
   * keys pass {@code publicKey}, and encapsulation with the given {@code m} as its one 32-byte draw
   * reproduces {@code c} and {@code K}. Every "invalid" key, a non-reduced coefficient (the 16
   * {@code ModulusOverflow} cases put it at indices 0, 255, 256, 511, 512, 767, 768 and 1023; 100
   * more have random non-reduced keys) or a wrong length, is rejected with {@link
   * InvalidKeyException} by {@code publicKey} and by {@code encapsulate}, without a draw.
   */
  @Test
  void wycheproofEncapsulation_throughTheAdapter() throws Exception {
    JsonObject root = load("/vectors/wycheproof/mlkem_1024_encaps_test.json");
    assertThat(root.get("algorithm").getAsString()).isEqualTo("ML-KEM");
    int valid = 0;
    int modulusOverflow = 0;
    int notReduced = 0;
    int wrongLength = 0;
    int total = 0;
    for (var element : root.getAsJsonArray("testGroups")) {
      JsonObject group = element.getAsJsonObject();
      assertThat(group.get("type").getAsString()).isEqualTo("MLKEMEncapsTest");
      assertThat(group.get("parameterSet").getAsString()).isEqualTo("ML-KEM-1024");
      for (var t : group.getAsJsonArray("tests")) {
        JsonObject test = t.getAsJsonObject();
        total++;
        String id = "tcId " + test.get("tcId").getAsInt();
        byte[] ek = hex(test, "ek");
        String result = test.get("result").getAsString();
        FixedDraws random = new FixedDraws(hex(test, "m"));
        BcMlKem1024 deterministic = new BcMlKem1024(random);
        if (result.equals("valid")) {
          assertThat(test.getAsJsonArray("flags")).as(id).isEmpty();
          PublicKey handle = deterministic.publicKey(ek);
          assertThat(handle).as(id).isEqualTo(new PublicKey(BcMlKem1024.ALG_ID, ek));

          Encapsulation encapsulation = deterministic.encapsulate(handle);

          assertThat(random.exhausted()).as(id + ": m drawn in one 32-byte draw").isTrue();
          assertThat(encapsulation.ciphertext()).as(id + " c").isEqualTo(hex(test, "c"));
          assertThat(encapsulation.sharedSecret()).as(id + " K").isEqualTo(hex(test, "K"));
          valid++;
          continue;
        }
        assertThat(result).as(id).isEqualTo("invalid");
        assertThatThrownBy(() -> deterministic.publicKey(ek))
            .as(id)
            .isInstanceOf(InvalidKeyException.class);
        PublicKey handle = new PublicKey(BcMlKem1024.ALG_ID, ek);
        assertThatThrownBy(() -> deterministic.encapsulate(handle))
            .as(id)
            .isInstanceOf(InvalidKeyException.class);
        assertThat(random.exhausted()).as(id + ": nothing drawn for a rejected key").isFalse();
        boolean flagged = test.getAsJsonArray("flags").toString().contains("\"ModulusOverflow\"");
        if (ek.length != 1568) {
          assertThat(flagged).as(id).isFalse();
          wrongLength++;
        } else if (flagged) {
          modulusOverflow++;
        } else {
          notReduced++;
        }
      }
    }
    assertThat(total).isEqualTo(root.get("numberOfTests").getAsInt()).isEqualTo(269);
    assertThat(valid).isEqualTo(133);
    assertThat(modulusOverflow).isEqualTo(16);
    assertThat(notReduced).isEqualTo(100);
    assertThat(wrongLength).isEqualTo(20);
  }

  // ---------------------------------------------------------------- adapter-specific

  /**
   * FIPS 203 §7.2: a key with one 12-bit coefficient {@code >= q = 3329} is not a valid
   * encapsulation key; BouncyCastle checks it, the adapter turns it into InvalidKeyException. The
   * bad coefficient is placed at the first and last index (1023: high nibble of bytes 1534/1535),
   * at both ends of an inner polynomial (256, 511) and at odd indices inside polynomials (1, 641),
   * so a check of only the first polynomial, only even coefficients or an off-by-one loop fails.
   */
  @Test
  void aNonReducedEncapsulationKeyIsRejected() throws Exception {
    byte[] ek = kem.deriveKeyPair(filled(0x31), NO_LABEL).publicKey().bytes();
    for (int index : new int[] {0, 1, 256, 511, 641, 1023}) {
      for (int value : new int[] {3329, 4095}) {
        byte[] bad = withCoefficient(ek, index, value);
        PublicKey handle = new PublicKey(BcMlKem1024.ALG_ID, bad);
        String id = "coefficient " + index + " = " + value;

        assertThatThrownBy(() -> kem.publicKey(bad)).as(id).isInstanceOf(InvalidKeyException.class);
        assertThatThrownBy(() -> kem.encapsulate(handle))
            .as(id)
            .isInstanceOf(InvalidKeyException.class);
      }
      // The highest reduced value, 3328 = q - 1, passes.
      byte[] edge = withCoefficient(ek, index, 3328);
      assertThat(kem.encapsulate(kem.publicKey(edge)).ciphertext())
          .as("coefficient " + index + " = 3328")
          .hasSize(1568);
    }
  }

  /** Sets 12-bit coefficient {@code index} (0..1023) of the t-hat part of {@code ek} to value. */
  private static byte[] withCoefficient(byte[] ek, int index, int value) {
    byte[] out = ek.clone();
    int at = (index / 2) * 3;
    if (index % 2 == 0) {
      out[at] = (byte) value;
      out[at + 1] = (byte) ((out[at + 1] & 0xF0) | (value >>> 8));
    } else {
      out[at + 1] = (byte) ((out[at + 1] & 0x0F) | ((value & 0x0F) << 4));
      out[at + 2] = (byte) (value >>> 4);
    }
    return out;
  }

  @Test
  void lengthsAreThoseOfTheSpec() {
    assertThat(kem.algId()).isEqualTo(im.redpanda.crypto.AlgId.of(0x0103));
    assertThat(kem.publicKeyLength()).isEqualTo(1568);
    assertThat(kem.privateKeyLength()).isEqualTo(64);
    assertThat(kem.seedLength()).isEqualTo(64);
    assertThat(kem.ciphertextLength()).isEqualTo(1568);
    assertThat(kem.sharedSecretLength()).isEqualTo(32);
  }

  @Test
  void aLabelOrAWrongSeedLengthIsRejected() {
    assertThatThrownBy(() -> kem.deriveKeyPair(filled(0x31), new byte[] {1}))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> kem.deriveKeyPair(new byte[32], NO_LABEL))
        .isInstanceOf(IllegalArgumentException.class);
    // 3168 bytes is what BouncyCastle would read as an expanded key; never accepted as a seed.
    assertThatThrownBy(() -> kem.deriveKeyPair(new byte[3168], NO_LABEL))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void aPrivateKeyThatIsNotA64ByteSeedIsRejected() throws Exception {
    KeyPair keys = kem.generateKeyPair();
    byte[] c = kem.encapsulate(keys.publicKey()).ciphertext();
    byte[] expanded =
        new MLKEMPrivateKeyParameters(ML_KEM_1024, keys.privateKey().bytes())
            .withPreferredFormat(MLKEMPrivateKeyParameters.EXPANDED_KEY)
            .getEncoded();

    assertThatThrownBy(() -> kem.decapsulate(new PrivateKey(BcMlKem1024.ALG_ID, expanded), c))
        .isInstanceOf(InvalidKeyException.class);
    assertThatThrownBy(() -> kem.decapsulate(new PrivateKey(BcMlKem1024.ALG_ID, new byte[32]), c))
        .isInstanceOf(InvalidKeyException.class);
  }

  @Test
  void productionKeyGenerationAndEncapsulationDrawOncePerOperation() throws Exception {
    RecordingRandom random = new RecordingRandom();
    BcMlKem1024 recording = new BcMlKem1024(random);

    KeyPair keys = recording.generateKeyPair();
    recording.encapsulate(keys.publicKey());

    assertThat(random.draws()).containsExactly(64, 32);
  }

  // ---------------------------------------------------------------- helpers

  private static byte[] bcDecapsulate(byte[] expandedDk, byte[] c) {
    return new MLKEMExtractor(new MLKEMPrivateKeyParameters(ML_KEM_1024, expandedDk))
        .extractSecret(c);
  }

  /** The tests of one ML-KEM-1024 group of an ACVP internal projection, checked by id and kind. */
  private static List<JsonObject> acvpGroup(String file, int tgId, String function) {
    JsonObject root = load("/vectors/acvp/" + file);
    List<JsonObject> tests = new ArrayList<>();
    for (var element : root.getAsJsonArray("testGroups")) {
      JsonObject group = element.getAsJsonObject();
      assertThat(group.get("parameterSet").getAsString()).isEqualTo("ML-KEM-1024");
      if (group.get("tgId").getAsInt() != tgId) {
        continue;
      }
      if (function != null) {
        assertThat(group.get("function").getAsString()).isEqualTo(function);
      }
      group.getAsJsonArray("tests").forEach(t -> tests.add(t.getAsJsonObject()));
    }
    return tests;
  }

  private static List<JsonObject> wycheproofTests() {
    JsonObject root = load("/vectors/wycheproof/mlkem_1024_test.json");
    List<JsonObject> tests = new ArrayList<>();
    for (var group : root.getAsJsonArray("testGroups")) {
      assertThat(group.getAsJsonObject().get("parameterSet").getAsString())
          .isEqualTo("ML-KEM-1024");
      group.getAsJsonObject().getAsJsonArray("tests").forEach(t -> tests.add(t.getAsJsonObject()));
    }
    assertThat(tests).hasSize(root.get("numberOfTests").getAsInt());
    return tests;
  }

  private static JsonObject load(String resource) {
    try (InputStream in = BcMlKem1024Test.class.getResourceAsStream(resource)) {
      if (in == null) {
        throw new IllegalStateException("missing test resource " + resource);
      }
      return JsonParser.parseReader(new InputStreamReader(in, StandardCharsets.UTF_8))
          .getAsJsonObject();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static byte[] hex(JsonObject test, String name) {
    return HEX.parseHex(test.get(name).getAsString());
  }

  private static byte[] concat(byte[] a, byte[] b) {
    byte[] out = Arrays.copyOf(a, a.length + b.length);
    System.arraycopy(b, 0, out, a.length, b.length);
    return out;
  }

  private static byte[] filled(int value) {
    byte[] seed = new byte[64];
    Arrays.fill(seed, (byte) value);
    return seed;
  }

  /**
   * Hands out the given byte strings, one per {@code nextBytes} call, and fails a draw of another
   * size: a known-answer test then also proves how the adapter draws.
   */
  private static final class FixedDraws extends SecureRandom {

    private static final long serialVersionUID = 1L;

    private final transient Deque<byte[]> draws = new ArrayDeque<>();

    FixedDraws(byte[]... draws) {
      for (byte[] draw : draws) {
        this.draws.add(draw.clone());
      }
    }

    @Override
    public synchronized void nextBytes(byte[] bytes) {
      byte[] next = draws.poll();
      if (next == null || next.length != bytes.length) {
        throw new AssertionError(
            "unexpected draw of "
                + bytes.length
                + " bytes, expected "
                + (next == null ? "none" : next.length));
      }
      System.arraycopy(next, 0, bytes, 0, next.length);
    }

    synchronized boolean exhausted() {
      return draws.isEmpty();
    }
  }
}
