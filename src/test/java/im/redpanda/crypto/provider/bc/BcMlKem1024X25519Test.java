package im.redpanda.crypto.provider.bc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import im.redpanda.crypto.AlgId;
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
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Random;
import org.bouncycastle.crypto.digests.SHAKEDigest;
import org.bouncycastle.crypto.params.MLKEMParameters;
import org.bouncycastle.crypto.params.MLKEMPrivateKeyParameters;
import org.bouncycastle.crypto.params.X25519PrivateKeyParameters;
import org.junit.jupiter.api.Test;

/**
 * {@link BcMlKem1024X25519}: the {@link KemContract}, the five S1 vectors of SPEC-crypto-agility
 * §2.4/§8.4 ({@code vectors/rp-mlkem1024-x25519/README.md}), the X25519 all-zero check in both
 * directions, the key checks and hostile input.
 */
class BcMlKem1024X25519Test extends KemContract {

  private static final HexFormat HEX = HexFormat.of();
  private static final String VECTORS = "/vectors/rp-mlkem1024-x25519/vectors.json";

  /**
   * The X25519 points whose shared secret is all zero for every private key (RFC 7748 §6.1, the
   * small-order points of the Wycheproof x25519 edge cases: 0, 1, the two points of order 8, p - 1,
   * p, p + 1), each also with the ignored top bit set: 14 encodings, the same as {@code
   * BcX25519Test#degeneratePeerKeys()}.
   */
  private static final List<byte[]> DEGENERATE_X25519_POINTS = degenerateX25519Points();

  private final BcMlKem1024X25519 kem = new BcMlKem1024X25519();

  @Override
  protected Kem kem() {
    return kem;
  }

  /** The five S1 vectors, each with its valid and its modified ({@code ct_bad}) ciphertext. */
  @Override
  protected List<KnownAnswer> knownAnswers() {
    List<KnownAnswer> answers = new ArrayList<>();
    for (JsonObject v : vectors()) {
      answers.add(new KnownAnswer(hex(v, "seed"), NO_LABEL, hex(v, "ct"), hex(v, "ss")));
      answers.add(new KnownAnswer(hex(v, "seed"), NO_LABEL, hex(v, "ct_bad"), hex(v, "ss_bad")));
    }
    assertThat(answers).hasSize(10);
    return answers;
  }

  /** A valid {@code ek_M} followed by each degenerate X25519 point as {@code ek_X}. */
  @Override
  protected List<byte[]> degenerateRecipientKeys() {
    byte[] ekM = Arrays.copyOf(kem.deriveKeyPair(filled(0x31), NO_LABEL).publicKey().bytes(), 1568);
    List<byte[]> keys = new ArrayList<>();
    for (byte[] point : DEGENERATE_X25519_POINTS) {
      keys.add(concat(ekM, point));
    }
    return keys;
  }

  // ---------------------------------------------------------------- S1 vectors

  @Test
  void s1Vectors_labelIsTheSpecLabel() {
    JsonObject root = load();
    assertThat(root.get("kem").getAsString()).isEqualTo("RP-MLKEM1024-X25519");
    assertThat(new String(hex(root, "label"), StandardCharsets.US_ASCII))
        .isEqualTo("rp-MLKEM1024-X25519-UG-v1");
  }

  /**
   * All five vectors byte for byte: key derivation, encapsulation with {@code m} and {@code sk_e}
   * as the two 32-byte draws (in this order), decapsulation of {@code ct} and of {@code ct_bad}
   * (ML-KEM's implicit rejection propagates into {@code ss}).
   */
  @Test
  void s1Vectors_byteForByte() throws Exception {
    int run = 0;
    for (JsonObject v : vectors()) {
      String id = "vector " + run;
      byte[] seed = hex(v, "seed");
      byte[] ek = hex(v, "ek");

      KeyPair keys = kem.deriveKeyPair(seed, NO_LABEL);
      assertThat(keys.publicKey().bytes()).as(id + " ek").isEqualTo(ek);
      assertThat(keys.privateKey().bytes())
          .as(id + ": the private key is the seed")
          .isEqualTo(seed);
      assertThat(Arrays.copyOfRange(ek, 1568, 1600)).as(id + " ek_x").isEqualTo(hex(v, "ek_x"));

      FixedDraws random = new FixedDraws(hex(v, "m"), hex(v, "sk_e"));
      BcMlKem1024X25519 deterministic = new BcMlKem1024X25519(random);
      Encapsulation encapsulation = deterministic.encapsulate(deterministic.publicKey(ek));
      assertThat(random.exhausted()).as(id + ": m then sk_e, 32 bytes each").isTrue();
      assertThat(encapsulation.ciphertext()).as(id + " ct").isEqualTo(hex(v, "ct"));
      assertThat(encapsulation.sharedSecret()).as(id + " ss").isEqualTo(hex(v, "ss"));

      assertThat(kem.decapsulate(keys.privateKey(), hex(v, "ct"))).as(id).isEqualTo(hex(v, "ss"));
      assertThat(kem.decapsulate(keys.privateKey(), hex(v, "ct_bad")))
          .as(id + " ct_bad")
          .isEqualTo(hex(v, "ss_bad"))
          .isNotEqualTo(hex(v, "ss"));
      run++;
    }
    assertThat(run).isEqualTo(5);
  }

  /**
   * The vector's {@code ss} recomputed from its own fields with the JDK's SHA3-256 (a second
   * implementation beside BouncyCastle's): pins the field order and the label of the hash.
   */
  @Test
  void s1Vectors_combinerHashFromTheFieldsWithTheJdk() throws Exception {
    byte[] label = hex(load(), "label");
    for (JsonObject v : vectors()) {
      byte[] ek = hex(v, "ek");
      byte[] ct = hex(v, "ct");
      MessageDigest sha3 = MessageDigest.getInstance("SHA3-256");
      sha3.update(hex(v, "ss_m"));
      sha3.update(hex(v, "ss_x"));
      sha3.update(ct, 0, 1568);
      sha3.update(ct, 1568, 32);
      sha3.update(ek, 0, 1568);
      sha3.update(ek, 1568, 32);
      sha3.update(label);
      assertThat(sha3.digest()).isEqualTo(hex(v, "ss"));
    }
  }

  /**
   * {@code e = SHAKE256(seed, 96)} against a second implementation: the expected values were
   * computed with Python 3.14 {@code hashlib.shake_256(seed).hexdigest(96)} for the five S1 seeds.
   * The split is checked too: {@code ek_M} from {@code d ‖ z = e[0:64]}, {@code ek_X} from {@code
   * sk_X = e[64:96]}.
   */
  @Test
  void seedExpansion_matchesPythonHashlibAndSplitsAsSpecified() {
    String[] pythonShake256 = {
      "433c8cc760a83c371c2a5d2e4cd80fbe096c0df2aea7f8110273a76d4e09d36dd6402223bc38dd7c854d00d38545b31f35dced73c1bf86a835d1962b26438106272a553c8a6d97be14e9ff19adeafcfc41dc086ed99a0e20273287748c92cea4",
      "2ecd8278a4f19a261358b21964570604884b0b1f527a45e5bce720f03c03584f02ce53c7a0a077dad05cbc0d73def29cf5ac5b7ab62c0d425aacd0aaf4ec22d9bd0c80462a04db53efd640a2a08aa8f059d26958386b64899cb442bd5f504cbb",
      "49be914531cb4884ed0a1da68605b152763ef4547c0407502a26ef8edb48fafb04e2754e882e5dfd54592a68fd86f3ecc0f9453eb115db48a61dbe5a13e07db489a91e51d43dc40ae98d3efd1f5e775080eb6d73cf4bcd04a05ec5283110acce",
      "2b802b067da8dc397e868360db0b661f36f150f7d054e8dc07c87374dffd8feb893ffcdcf1ec2ed6aed53a8867bf157d87edbbc2f802bdc154a30f4ca88070e29965f169b1db5a69a0532f71fcc19e648aeab295acf334d11ff1026af2389ea0",
      "7f758bdd1bbb65d970e9c11c94e30e00990c1c751425e7adb937cc2513c1e7d01419092570dbf55c5a2ca82db1b7a784bcd4adfbef1682538062346ce2bc9b70fd0c1a3bd0187527174a771d8be5c6bb75c19c1741b99aacf4d69c8568e688e7",
    };
    List<JsonObject> vectors = vectors();
    for (int i = 0; i < 5; i++) {
      byte[] seed = hex(vectors.get(i), "seed");
      byte[] e = new byte[96];
      SHAKEDigest shake = new SHAKEDigest(256);
      shake.update(seed, 0, seed.length);
      shake.doFinal(e, 0, 96);
      assertThat(e).as("vector %d", i).isEqualTo(HEX.parseHex(pythonShake256[i]));

      byte[] ekM =
          new MLKEMPrivateKeyParameters(MLKEMParameters.ml_kem_1024, Arrays.copyOf(e, 64))
              .getPublicKey();
      byte[] ekX = new X25519PrivateKeyParameters(e, 64).generatePublicKey().getEncoded();
      assertThat(kem.deriveKeyPair(seed, NO_LABEL).publicKey().bytes())
          .as("vector %d", i)
          .isEqualTo(concat(ekM, ekX));
    }
  }

  // ---------------------------------------------------------------- randomness

  @Test
  void generateKeyPairDrawsTheSeedInOne32ByteDraw() {
    JsonObject v = vectors().get(0);
    FixedDraws random = new FixedDraws(hex(v, "seed"));

    KeyPair keys = new BcMlKem1024X25519(random).generateKeyPair();

    assertThat(random.exhausted()).isTrue();
    assertThat(keys.publicKey().bytes()).isEqualTo(hex(v, "ek"));
    assertThat(keys.privateKey().bytes()).isEqualTo(hex(v, "seed"));
  }

  @Test
  void productionKeyGenerationAndEncapsulationDrawAsDeclared() throws Exception {
    RecordingRandom random = new RecordingRandom();
    BcMlKem1024X25519 recording = new BcMlKem1024X25519(random);

    KeyPair keys = recording.generateKeyPair();
    recording.encapsulate(keys.publicKey());

    assertThat(random.draws()).containsExactly(32, 32, 32);
  }

  // ---------------------------------------------------------------- X25519 all-zero check

  /**
   * Every degenerate point as {@code ek_X}: {@code publicKey} wraps it (it computes no X25519, as
   * {@link BcX25519#publicKey}), {@code encapsulate} throws {@link InvalidKeyException}.
   */
  @Test
  void aDegeneratePointAsEkXIsRejectedByEncapsulate() throws Exception {
    List<byte[]> keys = degenerateRecipientKeys();
    assertThat(keys).hasSize(14);
    for (byte[] ek : keys) {
      String id = HEX.formatHex(ek, 1568, 1600);
      PublicKey handle = kem.publicKey(ek);

      assertThatThrownBy(() -> kem.encapsulate(handle))
          .as(id)
          .isInstanceOf(InvalidKeyException.class);
    }
  }

  /**
   * Every degenerate point as {@code ct_X}, after a valid {@code ct_M}: {@code decapsulate} throws
   * a {@link GeneralSecurityException} (a rejected ciphertext, not a bad key handle) instead of
   * returning a secret that depends on ML-KEM alone.
   */
  @Test
  void aDegeneratePointAsCtXIsRejectedByDecapsulate() throws Exception {
    KeyPair keys = kem.generateKeyPair();
    byte[] ct = kem.encapsulate(keys.publicKey()).ciphertext();
    int rejected = 0;
    for (byte[] point : DEGENERATE_X25519_POINTS) {
      byte[] bad = concat(Arrays.copyOf(ct, 1568), point);

      assertThatThrownBy(() -> kem.decapsulate(keys.privateKey(), bad))
          .as(HEX.formatHex(point))
          .isExactlyInstanceOf(GeneralSecurityException.class);
      rejected++;
    }
    assertThat(rejected).isEqualTo(14);
  }

  // ---------------------------------------------------------------- key checks

  /**
   * FIPS 203 §7.2 on {@code ek_M}: a coefficient {@code >= q = 3329} at the first, last, inner
   * boundary and odd positions is rejected by {@code publicKey} and {@code encapsulate} with {@link
   * InvalidKeyException}; {@code 3328} passes.
   */
  @Test
  void aNonReducedEkMIsRejected() throws Exception {
    byte[] ek = kem.deriveKeyPair(filled(0x31), NO_LABEL).publicKey().bytes();
    for (int index : new int[] {0, 1, 256, 511, 641, 1023}) {
      for (int value : new int[] {3329, 4095}) {
        byte[] bad = withCoefficient(ek, index, value);
        PublicKey handle = new PublicKey(BcMlKem1024X25519.ALG_ID, bad);
        String id = "coefficient " + index + " = " + value;

        assertThatThrownBy(() -> kem.publicKey(bad)).as(id).isInstanceOf(InvalidKeyException.class);
        assertThatThrownBy(() -> kem.encapsulate(handle))
            .as(id)
            .isInstanceOf(InvalidKeyException.class);
      }
      byte[] edge = withCoefficient(ek, index, 3328);
      assertThat(kem.encapsulate(kem.publicKey(edge)).ciphertext())
          .as("coefficient " + index + " = 3328")
          .hasSize(1600);
    }
  }

  @Test
  void publicKeysOfTheWrongLengthAreRejected() {
    byte[] ek = kem.deriveKeyPair(filled(0x31), NO_LABEL).publicKey().bytes();
    assertThatThrownBy(() -> kem.publicKey(null)).isInstanceOf(InvalidKeyException.class);
    for (int length : new int[] {0, 32, 1568, 1599, 1601, 3200}) {
      byte[] encoded = Arrays.copyOf(ek, length);
      assertThatThrownBy(() -> kem.publicKey(encoded))
          .as("length %d", length)
          .isInstanceOf(InvalidKeyException.class);
      PublicKey handle = new PublicKey(BcMlKem1024X25519.ALG_ID, encoded);
      assertThatThrownBy(() -> kem.encapsulate(handle))
          .as("length %d", length)
          .isInstanceOf(InvalidKeyException.class);
    }
    assertThatThrownBy(() -> kem.encapsulate(null)).isInstanceOf(InvalidKeyException.class);
  }

  /** A private key that is not the 32-byte seed (e.g. the 96-byte expansion) is rejected. */
  @Test
  void privateKeysOfTheWrongLengthAreRejected() throws Exception {
    KeyPair keys = kem.generateKeyPair();
    byte[] ct = kem.encapsulate(keys.publicKey()).ciphertext();
    for (int length : new int[] {0, 31, 33, 64, 96}) {
      PrivateKey handle = new PrivateKey(BcMlKem1024X25519.ALG_ID, new byte[length]);
      assertThatThrownBy(() -> kem.decapsulate(handle, ct))
          .as("length %d", length)
          .isInstanceOf(InvalidKeyException.class);
    }
    assertThatThrownBy(() -> kem.decapsulate(null, ct)).isInstanceOf(InvalidKeyException.class);
  }

  @Test
  void ciphertextsOfTheWrongLengthAreRejected() throws Exception {
    KeyPair keys = kem.generateKeyPair();
    byte[] ct = kem.encapsulate(keys.publicKey()).ciphertext();
    assertThatThrownBy(() -> kem.decapsulate(keys.privateKey(), null))
        .isInstanceOf(GeneralSecurityException.class);
    for (int length : new int[] {0, 32, 1568, 1599, 1601, 3200}) {
      byte[] bad = Arrays.copyOf(ct, length);
      assertThatThrownBy(() -> kem.decapsulate(keys.privateKey(), bad))
          .as("length %d", length)
          .isInstanceOf(GeneralSecurityException.class);
    }
  }

  /** Handles of the building block ML-KEM-1024 ({@code 0x0103}) are another algorithm's. */
  @Test
  void handlesOfTheMlKemBuildingBlockAreRejected() throws Exception {
    BcMlKem1024 mlKem = new BcMlKem1024();
    KeyPair mlKeys = mlKem.generateKeyPair();
    KeyPair keys = kem.generateKeyPair();
    byte[] ct = kem.encapsulate(keys.publicKey()).ciphertext();

    assertThatThrownBy(() -> kem.encapsulate(mlKeys.publicKey()))
        .isInstanceOf(InvalidKeyException.class);
    assertThatThrownBy(
            () -> kem.encapsulate(new PublicKey(BcMlKem1024.ALG_ID, keys.publicKey().bytes())))
        .isInstanceOf(InvalidKeyException.class);
    assertThatThrownBy(
            () ->
                kem.decapsulate(new PrivateKey(BcMlKem1024.ALG_ID, keys.privateKey().bytes()), ct))
        .isInstanceOf(InvalidKeyException.class);
    assertThatThrownBy(() -> kem.decapsulate(mlKeys.privateKey(), ct))
        .isInstanceOf(InvalidKeyException.class);
  }

  /**
   * Random bytes of the right lengths as public key and ciphertext: the adapter returns or throws a
   * {@link GeneralSecurityException}, never an unchecked exception.
   */
  @Test
  void hostileInputRaisesNoUncheckedException() throws Exception {
    Random random = new Random(0x0120);
    KeyPair keys = kem.generateKeyPair();
    byte[] ekM = Arrays.copyOf(keys.publicKey().bytes(), 1568);
    for (int i = 0; i < 100; i++) {
      byte[] noise = new byte[1600];
      random.nextBytes(noise);
      byte[] ekX = Arrays.copyOfRange(noise, 1568, 1600);
      for (byte[] ek : new byte[][] {noise, concat(ekM, ekX)}) {
        try {
          kem.encapsulate(new PublicKey(BcMlKem1024X25519.ALG_ID, ek));
        } catch (InvalidKeyException expected) {
          // rejected as a key: fine
        }
      }
      try {
        assertThat(kem.decapsulate(keys.privateKey(), noise)).hasSize(32);
      } catch (GeneralSecurityException expected) {
        // rejected as a ciphertext: fine
      }
    }
  }

  // ---------------------------------------------------------------- declarations

  @Test
  void lengthsAreThoseOfTheSpec() {
    assertThat(kem.algId()).isEqualTo(AlgId.of(0x0120));
    assertThat(kem.publicKeyLength()).isEqualTo(1600);
    assertThat(kem.privateKeyLength()).isEqualTo(32);
    assertThat(kem.seedLength()).isEqualTo(32);
    assertThat(kem.ciphertextLength()).isEqualTo(1600);
    assertThat(kem.sharedSecretLength()).isEqualTo(32);
  }

  @Test
  void aLabelOrAWrongSeedLengthIsRejected() {
    assertThatThrownBy(() -> kem.deriveKeyPair(filled(0x31), new byte[] {1}))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> kem.deriveKeyPair(new byte[31], NO_LABEL))
        .isInstanceOf(IllegalArgumentException.class);
    // 64 bytes is the ML-KEM building block's d || z; never accepted as this KEM's seed.
    assertThatThrownBy(() -> kem.deriveKeyPair(new byte[64], NO_LABEL))
        .isInstanceOf(IllegalArgumentException.class);
  }

  // ---------------------------------------------------------------- helpers

  private static List<byte[]> degenerateX25519Points() {
    List<byte[]> points = new ArrayList<>();
    for (String canonical :
        new String[] {
          "0000000000000000000000000000000000000000000000000000000000000000",
          "0100000000000000000000000000000000000000000000000000000000000000",
          "e0eb7a7c3b41b8ae1656e3faf19fc46ada098deb9c32b1fd866205165f49b800",
          "5f9c95bca3508c24b1d0b1559c83ef5b04445cc4581c8e86d8224eddd09f1157",
          "ecffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f",
          "edffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f",
          "eeffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f",
        }) {
      byte[] point = HEX.parseHex(canonical);
      points.add(point);
      byte[] highBit = point.clone();
      highBit[31] |= (byte) 0x80;
      points.add(highBit);
    }
    return List.copyOf(points);
  }

  /** Sets 12-bit coefficient {@code index} (0..1023) of the t-hat part of {@code ek_M}. */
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

  private static List<JsonObject> vectors() {
    JsonArray array = load().getAsJsonArray("vectors");
    List<JsonObject> vectors = new ArrayList<>();
    array.forEach(v -> vectors.add(v.getAsJsonObject()));
    assertThat(vectors).hasSize(5);
    return vectors;
  }

  private static JsonObject load() {
    try (InputStream in = BcMlKem1024X25519Test.class.getResourceAsStream(VECTORS)) {
      if (in == null) {
        throw new IllegalStateException("missing test resource " + VECTORS);
      }
      return JsonParser.parseReader(new InputStreamReader(in, StandardCharsets.UTF_8))
          .getAsJsonObject();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static byte[] hex(JsonObject object, String name) {
    return HEX.parseHex(object.get(name).getAsString());
  }

  private static byte[] concat(byte[] a, byte[] b) {
    byte[] out = Arrays.copyOf(a, a.length + b.length);
    System.arraycopy(b, 0, out, a.length, b.length);
    return out;
  }

  private static byte[] filled(int value) {
    byte[] seed = new byte[32];
    Arrays.fill(seed, (byte) value);
    return seed;
  }
}
