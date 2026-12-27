package im.redpanda.crypto.provider.bc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.Encapsulation;
import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.SignatureBlock;
import im.redpanda.crypto.Signer;
import im.redpanda.crypto.Verifier;
import im.redpanda.crypto.suite.SignatureSet;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.InvalidKeyException;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.bouncycastle.crypto.digests.SHA3Digest;
import org.bouncycastle.crypto.digests.SHAKEDigest;
import org.bouncycastle.math.ec.rfc7748.X25519;
import org.bouncycastle.pqc.crypto.mlkem.MLKEMGenerator;
import org.bouncycastle.pqc.crypto.mlkem.MLKEMParameters;
import org.bouncycastle.pqc.crypto.mlkem.MLKEMPublicKeyParameters;
import org.junit.jupiter.api.Test;

/**
 * The cross-language vector files of SPEC-crypto-agility §8.4 under {@code
 * src/test/resources/crypto-vectors/} (format and regeneration: the {@code README.md} there): Java
 * generates them, the Dart light client verifies them byte for byte (T216).
 *
 * <p>Two checks: the generator run in memory must reproduce every committed file exactly (drift),
 * and every case of the committed files is verified independently through the production adapters
 * and {@link SignatureSet}: positive cases must verify, negative cases must be rejected. With
 * {@code -Dcrypto.vectors.write=true} the generator rewrites the files instead of comparing.
 */
class CrossLanguageVectorsTest {

  static final String WRITE_PROPERTY = "crypto.vectors.write";

  private static final String RESOURCE_DIR = "crypto-vectors";
  private static final Path SOURCE_DIR = Path.of("src", "test", "resources", RESOURCE_DIR);

  static final String KEM_FILE = "kem-0x0120.json";
  static final String SIG_S_H_FILE = "signature-block-S-H.json";
  static final String SIG_S_C_FILE = "signature-block-S-C.json";

  private static final String DART_KEM_FILE = "kem-0x0120-dart.json";
  private static final String DART_KEM_FILE_SHA256 =
      "8e770a3d3c3e60a4685b7d883a345791cae42d6588ddc008af9bac45596933a3";

  private static final String S1_VECTORS = "/vectors/rp-mlkem1024-x25519/vectors.json";

  private static final HexFormat HEX = HexFormat.of();
  private static final Gson GSON =
      new GsonBuilder().setPrettyPrinting().disableHtmlEscaping().serializeNulls().create();
  private static final byte[] NO_LABEL = new byte[0];

  /**
   * Prefix of every derived input: {@code SHAKE256(ASCII(PREFIX + file + "/" + field + "/" + i))}.
   */
  static final String DERIVATION_PREFIX = "rp-crypto-vectors-v1/";

  private static final String DERIVATION =
      "SHAKE256(ASCII(\"" + DERIVATION_PREFIX + "<file>/<field>/<index>\"), <length>)";

  private static final int ML_KEM_CT_LENGTH = 1568;

  /** {@code ct_bad}: this byte of {@code ct} (inside {@code ct_M}) XOR this mask, as in S1. */
  private static final int CT_BAD_INDEX = 777;

  private static final int CT_BAD_MASK = 0x10;

  /** {@code ct_bad_x}: the first byte of {@code ct_X} XOR this mask. */
  private static final int CT_BAD_X_INDEX = ML_KEM_CT_LENGTH;

  private static final int CT_BAD_X_MASK = 0x01;
  private static final int GENERATED_KEM_VECTORS = 3;
  private static final int KEM_LENGTH = 1600;
  private static final int X25519_LENGTH = 32;

  /** A point of order 8 on Curve25519 (RFC 7748 §6.1 small-order list): X25519 gives zero. */
  private static final String X25519_ORDER_8 =
      "e0eb7a7c3b41b8ae1656e3faf19fc46ada098deb9c32b1fd866205165f49b800";

  /**
   * Further encodings whose X25519 output is all zero for every scalar (checked by {@link
   * #checkKemErrorReason}): name suffix, hex, description. A byte-wise deny list of 0 and the
   * order-8 point does not catch them; only the all-zero output check does.
   */
  private static final String[][] X25519_ZERO_OUTPUT = {
    {
      "one",
      "0100000000000000000000000000000000000000000000000000000000000000",
      "u = 1, a point of order 4"
    },
    {
      "p-minus-1",
      "ecffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f",
      "u = p - 1 = -1, a point of order 4 (on the twist)"
    },
    {
      "p",
      "edffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f",
      "u = p, the non-canonical encoding of u = 0 (RFC 7748 decodes it modulo p)"
    },
    {
      "zero-high-bit",
      "0000000000000000000000000000000000000000000000000000000000000080",
      "u = 0 with bit 255 set (RFC 7748 masks bit 255, so this is u = 0)"
    },
  };

  /** The KEM vector whose {@code seed}, {@code ek} and {@code ct} the error cases modify. */
  private static final int KEM_ERROR_BASE = 0;

  private static final int ML_KEM_Q = 3329;

  private static final int ED25519 = 0x0201;
  private static final int ML_DSA_87 = 0x0203;
  private static final int SLH_DSA_SHA2_256S = 0x0210;

  // ================================================================ drift check

  @Test
  void committedFilesMatchTheGenerator() throws Exception {
    Map<String, String> generated = generateAll();
    boolean write = Boolean.getBoolean(WRITE_PROPERTY);
    for (Map.Entry<String, String> file : generated.entrySet()) {
      if (write) {
        Files.createDirectories(SOURCE_DIR);
        Files.writeString(SOURCE_DIR.resolve(file.getKey()), file.getValue());
      } else {
        assertThat(resource(file.getKey()))
            .as(file.getKey() + " drifted from its generator; see crypto-vectors/README.md")
            .isEqualTo(file.getValue());
      }
    }
  }

  @Test
  void filesStayModest() {
    int total = 0;
    for (String file : List.of(KEM_FILE, SIG_S_H_FILE, SIG_S_C_FILE)) {
      total += resource(file).getBytes(StandardCharsets.UTF_8).length;
    }
    assertThat(total).isLessThan(350 * 1024);
  }

  // ================================================================ independent verification: KEM

  @Test
  void kemFile_everyVectorVerifiesThroughTheAdapter() throws Exception {
    JsonObject root = parse(KEM_FILE);
    assertThat(root.get("formatVersion").getAsInt()).isEqualTo(1);
    assertThat(root.get("algId").getAsString()).isEqualTo("0120");
    assertThat(new String(hex(root, "label"), StandardCharsets.US_ASCII))
        .isEqualTo("rp-MLKEM1024-X25519-UG-v1");

    List<JsonObject> s1 = s1Vectors();
    BcMlKem1024X25519 kem = new BcMlKem1024X25519();
    JsonArray vectors = root.getAsJsonArray("vectors");
    assertThat(vectors).hasSize(s1.size() + GENERATED_KEM_VECTORS);
    for (int i = 0; i < vectors.size(); i++) {
      JsonObject v = vectors.get(i).getAsJsonObject();
      String id = "vector " + i;

      if (i < s1.size()) {
        JsonObject original = s1.get(i);
        assertThat(v.get("source").getAsString()).isEqualTo("S1");
        for (String field : original.keySet()) {
          assertThat(v.get(field).getAsString())
              .as(id + " " + field + " is the S1 value")
              .isEqualTo(original.get(field).getAsString());
        }
      } else {
        int index = i - s1.size();
        assertThat(v.get("source").getAsString()).isEqualTo("generated");
        assertThat(hex(v, "seed")).isEqualTo(derive(KEM_FILE, "seed", index, 32));
        assertThat(hex(v, "m")).isEqualTo(derive(KEM_FILE, "m", index, 32));
        assertThat(hex(v, "sk_e")).isEqualTo(derive(KEM_FILE, "sk_e", index, 32));
      }

      checkKemVector(id, v, kem);
    }
  }

  /** The vectors the Dart adapter generated: encapsulation builds bytes on the sending side. */
  @Test
  void dartKemFile_everyVectorVerifiesThroughTheAdapter() throws Exception {
    assertThat(
            HEX.formatHex(
                MessageDigest.getInstance("SHA-256")
                    .digest(resource(DART_KEM_FILE).getBytes(StandardCharsets.UTF_8))))
        .isEqualTo(DART_KEM_FILE_SHA256);
    JsonObject root = parse(DART_KEM_FILE);
    assertThat(root.get("formatVersion").getAsInt()).isEqualTo(1);
    assertThat(root.get("algId").getAsString()).isEqualTo("0120");
    assertThat(root.getAsJsonArray("errors")).isEmpty();
    BcMlKem1024X25519 kem = new BcMlKem1024X25519();
    JsonArray vectors = root.getAsJsonArray("vectors");
    assertThat(vectors).hasSize(8);
    for (int i = 0; i < vectors.size(); i++) {
      JsonObject v = vectors.get(i).getAsJsonObject();
      assertThat(v.get("source").getAsString()).isEqualTo("dart");
      assertThat(hex(v, "seed")).isEqualTo(derive(DART_KEM_FILE, "seed", i, 32));
      assertThat(hex(v, "m")).isEqualTo(derive(DART_KEM_FILE, "m", i, 32));
      assertThat(hex(v, "sk_e")).isEqualTo(derive(DART_KEM_FILE, "sk_e", i, 32));
      checkKemVector("dart vector " + i, v, kem);
    }
  }

  private static void checkKemVector(String id, JsonObject v, BcMlKem1024X25519 kem)
      throws GeneralSecurityException {
    byte[] seed = hex(v, "seed");
    byte[] ek = hex(v, "ek");
    byte[] ct = hex(v, "ct");
    byte[] ss = hex(v, "ss");

    // The intermediates, each stage independently of the adapter (BouncyCastle directly).
    assertThat(hex(v, "e")).as(id + " e").isEqualTo(shake256(seed, 96));
    byte[] ekX = Arrays.copyOfRange(ek, ML_KEM_CT_LENGTH, KEM_LENGTH);
    byte[] ctX = Arrays.copyOfRange(ct, ML_KEM_CT_LENGTH, KEM_LENGTH);
    assertThat(hex(v, "ek_x")).as(id + " ek_x").isEqualTo(ekX);
    assertThat(hex(v, "ek_x")).isEqualTo(x25519Base(Arrays.copyOfRange(hex(v, "e"), 64, 96)));
    assertThat(hex(v, "ss_m")).as(id + " ss_m").isEqualTo(mlKemSecret(ek, hex(v, "m")));
    assertThat(hex(v, "ss_x")).as(id + " ss_x").isEqualTo(x25519(hex(v, "sk_e"), ekX));
    assertThat(x25519Base(hex(v, "sk_e"))).as(id + " ct_x").isEqualTo(ctX);
    assertThat(combine(hex(v, "ss_m"), hex(v, "ss_x"), ct, ek)).as(id + " ss").isEqualTo(ss);

    KeyPair keys = kem.deriveKeyPair(seed, NO_LABEL);
    assertThat(keys.publicKey().bytes()).as(id + " ek").isEqualTo(ek);
    FixedDraws draws = new FixedDraws(hex(v, "m"), hex(v, "sk_e"));
    Encapsulation enc = new BcMlKem1024X25519(draws).encapsulate(kem.publicKey(ek));
    assertThat(draws.exhausted()).isTrue();
    assertThat(enc.ciphertext()).as(id + " ct").isEqualTo(ct);
    assertThat(enc.sharedSecret()).as(id + " ss").isEqualTo(ss);
    assertThat(kem.decapsulate(keys.privateKey(), ct)).as(id).isEqualTo(ss);

    assertThat(hex(v, "ct_bad")).isEqualTo(flip(ct, CT_BAD_INDEX, CT_BAD_MASK));
    assertThat(kem.decapsulate(keys.privateKey(), hex(v, "ct_bad")))
        .as(id + " ct_bad")
        .isEqualTo(hex(v, "ss_bad"))
        .isNotEqualTo(ss);
    assertThat(hex(v, "ct_bad_x")).isEqualTo(flip(ct, CT_BAD_X_INDEX, CT_BAD_X_MASK));
    assertThat(kem.decapsulate(keys.privateKey(), hex(v, "ct_bad_x")))
        .as(id + " ct_bad_x")
        .isEqualTo(hex(v, "ss_bad_x"))
        .isNotEqualTo(ss)
        .isNotEqualTo(hex(v, "ss_bad"));
  }

  @Test
  void kemFile_everyErrorCaseIsRejectedByTheAdapter() throws Exception {
    JsonObject root = parse(KEM_FILE);
    JsonArray vectors = root.getAsJsonArray("vectors");
    BcMlKem1024X25519 kem = new BcMlKem1024X25519();
    int encapsulate = 0;
    int decapsulate = 0;
    for (JsonElement element : root.getAsJsonArray("errors")) {
      JsonObject c = element.getAsJsonObject();
      String id = "error case " + c.get("name").getAsString();
      assertThat(c.get("expect").getAsString()).as(id).isEqualTo("error");
      JsonObject base = vectors.get(c.get("vector").getAsInt()).getAsJsonObject();
      String field = c.get("field").getAsString();
      byte[] input =
          patch(
              hex(base, field),
              c.get("offset").getAsInt(),
              hex(c, "replace"),
              c.get("length").getAsInt());
      String reason = c.get("reason").getAsString();
      switch (c.get("operation").getAsString()) {
        case "encapsulate" -> {
          assertThat(field).isEqualTo("ek");
          encapsulate++;
          checkKemErrorReason(id, reason, input);
          FixedDraws draws = new FixedDraws(hex(base, "m"), hex(base, "sk_e"));
          assertThatThrownBy(
                  () -> new BcMlKem1024X25519(draws).encapsulate(new PublicKey(kem.algId(), input)))
              .as(id)
              .isInstanceOf(InvalidKeyException.class);
          if (input.length != KEM_LENGTH || reason.startsWith("ek_M")) {
            assertThatThrownBy(() -> kem.publicKey(input))
                .as(id)
                .isInstanceOf(InvalidKeyException.class);
          }
        }
        case "decapsulate" -> {
          assertThat(field).isEqualTo("ct");
          decapsulate++;
          checkKemErrorReason(id, reason, input);
          PrivateKey key = kem.deriveKeyPair(hex(base, "seed"), NO_LABEL).privateKey();
          assertThatThrownBy(() -> kem.decapsulate(key, input))
              .as(id)
              .isInstanceOf(GeneralSecurityException.class);
        }
        default -> throw new AssertionError(id + ": unknown operation");
      }
    }
    assertThat(encapsulate).isEqualTo(5 + X25519_ZERO_OUTPUT.length);
    assertThat(decapsulate).isEqualTo(4 + X25519_ZERO_OUTPUT.length);
  }

  /** The stated reason holds for the input, independently of the adapter. */
  private static void checkKemErrorReason(String id, String reason, byte[] input) {
    if (reason.startsWith("length")) {
      assertThat(input.length).as(id).isNotEqualTo(KEM_LENGTH);
      return;
    }
    assertThat(input).as(id).hasSize(KEM_LENGTH);
    if (reason.startsWith("ek_M")) {
      int coefficient = (input[0] & 0xFF) | (input[1] & 0x0F) << 8;
      assertThat(coefficient).as(id + " coefficient 0").isEqualTo(ML_KEM_Q);
      return;
    }
    // ek_X / ct_X a small-order point: X25519 with any scalar gives 32 zero bytes.
    assertThat(reason).as(id).containsAnyOf("ek_X", "ct_X");
    byte[] point = Arrays.copyOfRange(input, ML_KEM_CT_LENGTH, KEM_LENGTH);
    for (int i = 0; i < 4; i++) {
      byte[] shared = new byte[X25519_LENGTH];
      X25519.scalarMult(derive("test", "scalar", i, 32), 0, point, 0, shared, 0);
      assertThat(shared).as(id + " X25519 output").isEqualTo(new byte[X25519_LENGTH]);
    }
  }

  // ================================================================ independent verification: sets

  @Test
  void signatureFiles_positiveCasesVerifyAndNegativeCasesAreRejected() throws Exception {
    for (String file : List.of(SIG_S_H_FILE, SIG_S_C_FILE)) {
      JsonObject root = parse(file);
      assertThat(root.get("formatVersion").getAsInt()).isEqualTo(1);
      assertThat(root.get("encoding").getAsString()).isEqualTo(SignatureSet.ENCODING);
      SignatureSet set = productionSet(root.get("set").getAsString());
      assertThat(ids(root.getAsJsonArray("algIds"))).isEqualTo(set.algIds());

      int positive = 0;
      int negative = 0;
      int malformed = 0;
      for (JsonElement element : root.getAsJsonArray("cases")) {
        JsonObject c = element.getAsJsonObject();
        String id = file + " " + c.get("name").getAsString();
        byte[] context = hex(c, "context");
        byte[] message = hex(c, "message");

        Map<AlgId, PublicKey> publicKeys = new LinkedHashMap<>();
        for (JsonElement m : c.getAsJsonArray("members")) {
          JsonObject member = m.getAsJsonObject();
          AlgId algId = id(member.get("algId").getAsString());
          KeyPair keys = adapter(algId).deriveKeyPair(hex(member, "seed"), NO_LABEL);
          assertThat(keys.publicKey().bytes()).as(id).isEqualTo(hex(member, "publicKey"));
          publicKeys.put(algId, keys.publicKey());
        }
        byte[] signedBytes = signedBytes(set.algIds(), context, message);
        assertThat(hex(c, "signedBytes")).as(id + " signedBytes").isEqualTo(signedBytes);

        List<SignatureBlock.Entry> entries = new ArrayList<>();
        for (JsonElement e : c.getAsJsonArray("block")) {
          JsonObject entry = e.getAsJsonObject();
          entries.add(
              new SignatureBlock.Entry(
                  id(entry.get("algId").getAsString()), hex(entry, "signature")));
        }
        boolean valid = c.get("valid").getAsBoolean();
        String expect = c.get("expect").getAsString();
        if (expect.equals("malformed")) {
          assertThat(valid).as(id).isFalse();
          assertThatThrownBy(() -> new SignatureBlock(entries))
              .as(id + " raw entry list")
              .isInstanceOf(IllegalArgumentException.class);
          malformed++;
        } else {
          assertThat(expect).as(id).isEqualTo(valid ? "valid" : "invalid");
          SignatureBlock block = new SignatureBlock(entries);
          assertThat(set.verify(publicKeys, context, message, block)).as(id).isEqualTo(valid);
          if (valid) {
            positive++;
          } else {
            negative++;
          }
        }
        checkCaseReason(id, c, set, publicKeys, signedBytes, entries);
      }
      assertThat(positive).as(file).isEqualTo(3);
      assertThat(negative).as(file).isGreaterThanOrEqualTo(5);
      // duplicate-entry; with more than one member also duplicate-replaces-member, unsorted.
      assertThat(malformed).as(file).isEqualTo(set.algIds().size() > 1 ? 3 : 1);
    }
  }

  /** The case's {@code reason} holds: each entry is (in)valid where the case says it is. */
  private static void checkCaseReason(
      String id,
      JsonObject c,
      SignatureSet set,
      Map<AlgId, PublicKey> publicKeys,
      byte[] signedBytes,
      List<SignatureBlock.Entry> entries) {
    String name = c.get("name").getAsString();
    List<AlgId> listed = entries.stream().map(SignatureBlock.Entry::algId).toList();
    List<AlgId> members = set.algIds();
    // Entries of set members that the case does not single out must verify over signedBytes.
    AlgId singled = null;
    switch (name.replaceAll("-0[0-9a-f]{3}$", "")) {
      case "valid-empty", "valid-context-and-message", "valid-max-context" ->
          assertThat(listed).as(id).isEqualTo(members);
      case "missing-entry" ->
          assertThat(listed).as(id).isEqualTo(members.subList(0, members.size() - 1));
      case "extra-foreign-entry" -> {
        assertThat(listed.subList(0, members.size())).as(id).isEqualTo(members);
        assertThat(listed).as(id).hasSize(members.size() + 1);
        assertThat(members).as(id).doesNotContain(listed.get(members.size()));
      }
      case "swapped-context" -> {
        byte[] signedContext = hex(c, "signedContext");
        assertThat(signedContext).as(id).isNotEqualTo(hex(c, "context"));
        byte[] actuallySigned = signedBytes(members, signedContext, hex(c, "message"));
        for (SignatureBlock.Entry entry : entries) {
          assertThat(verifies(publicKeys, entry, actuallySigned)).as(id).isTrue();
          assertThat(verifies(publicKeys, entry, signedBytes)).as(id).isFalse();
        }
        return;
      }
      case "tampered" -> {
        singled = id(name.substring(name.length() - 4));
        assertThat(listed).as(id).isEqualTo(members);
        SignatureBlock.Entry tampered = entries.get(members.indexOf(singled));
        assertThat(verifies(publicKeys, tampered, signedBytes)).as(id).isFalse();
        SignatureBlock.Entry restored =
            new SignatureBlock.Entry(singled, flip(tampered.signature(), 0, 0x01));
        assertThat(verifies(publicKeys, restored, signedBytes)).as(id + " untampered").isTrue();
      }
      case "cross-set-component" -> {
        singled = AlgId.of(ED25519);
        List<AlgId> otherIds =
            set.name().equals("S-H")
                ? List.of(AlgId.of(ED25519))
                : List.of(AlgId.of(ED25519), AlgId.of(ML_DSA_87));
        byte[] otherSignedBytes = signedBytes(otherIds, hex(c, "context"), hex(c, "message"));
        assertThat(hex(c, "otherSignedBytes")).as(id).isEqualTo(otherSignedBytes);
        SignatureBlock.Entry foreign = entries.get(0);
        assertThat(verifies(publicKeys, foreign, otherSignedBytes)).as(id).isTrue();
        assertThat(verifies(publicKeys, foreign, signedBytes)).as(id).isFalse();
      }
      case "duplicate-entry" -> {
        assertThat(listed).as(id).hasSize(members.size() + 1);
        assertThat(listed.get(0)).as(id).isEqualTo(listed.get(1)).isEqualTo(AlgId.of(ED25519));
        assertThat(listed.stream().distinct().toList()).as(id).isEqualTo(members);
      }
      case "duplicate-replaces-member" -> {
        assertThat(listed).as(id).hasSize(members.size());
        assertThat(listed.get(listed.size() - 1)).as(id).isEqualTo(listed.get(0));
        assertThat(listed).as(id).doesNotContain(members.get(members.size() - 1));
        assertThat(listed.stream().distinct().toList())
            .as(id)
            .isEqualTo(members.subList(0, members.size() - 1));
      }
      case "unsorted-entries" -> {
        List<AlgId> descending = new ArrayList<>(members);
        Collections.reverse(descending);
        assertThat(listed).as(id).isEqualTo(descending);
      }
      case "wrong-length" -> {
        singled = id(name.substring(name.length() - 4));
        assertThat(listed).as(id).isEqualTo(members);
        SignatureBlock.Entry wrong = entries.get(members.indexOf(singled));
        int length = adapter(singled).signer().signatureLength();
        assertThat(wrong.signature()).as(id).hasSize(length + 1);
        assertThat(wrong.signature()[length]).as(id).isZero();
        assertThat(verifies(publicKeys, wrong, signedBytes)).as(id).isFalse();
        SignatureBlock.Entry trimmed =
            new SignatureBlock.Entry(singled, Arrays.copyOf(wrong.signature(), length));
        assertThat(verifies(publicKeys, trimmed, signedBytes)).as(id + " trimmed").isTrue();
      }
      default -> throw new AssertionError(id + ": no reason check for this case");
    }
    for (SignatureBlock.Entry entry : entries) {
      if (members.contains(entry.algId()) && !entry.algId().equals(singled)) {
        assertThat(verifies(publicKeys, entry, signedBytes))
            .as(id + " entry " + entry.algId() + " over signedBytes")
            .isTrue();
      }
    }
  }

  private static boolean verifies(
      Map<AlgId, PublicKey> publicKeys, SignatureBlock.Entry entry, byte[] signedBytes) {
    return adapter(entry.algId())
        .verify(publicKeys.get(entry.algId()), signedBytes, entry.signature());
  }

  // ================================================================ generator

  static Map<String, String> generateAll() throws GeneralSecurityException {
    Map<String, String> files = new LinkedHashMap<>();
    files.put(KEM_FILE, render(kemFile()));
    files.put(SIG_S_H_FILE, render(signatureFile("S-H", SIG_S_H_FILE)));
    files.put(SIG_S_C_FILE, render(signatureFile("S-C", SIG_S_C_FILE)));
    files.putAll(IdentityVectorsTest.generate());
    files.putAll(PolicyVectorsTest.generate());
    files.putAll(UpdateVectorsTest.generate());
    return files;
  }

  private static JsonObject kemFile() throws GeneralSecurityException {
    JsonObject root = new JsonObject();
    root.addProperty("formatVersion", 1);
    root.addProperty("kem", "RP-MLKEM1024-X25519");
    root.addProperty("algId", "0120");
    root.addProperty(
        "label", HEX.formatHex("rp-MLKEM1024-X25519-UG-v1".getBytes(StandardCharsets.US_ASCII)));
    root.addProperty("derivation", DERIVATION);
    root.add("ct_bad_flip", flipDescription(CT_BAD_INDEX, CT_BAD_MASK));
    root.add("ct_bad_x_flip", flipDescription(CT_BAD_X_INDEX, CT_BAD_X_MASK));

    JsonArray vectors = new JsonArray();
    for (JsonObject s1 : s1Vectors()) {
      vectors.add(kemVector("S1", hex(s1, "seed"), hex(s1, "m"), hex(s1, "sk_e")));
    }
    for (int i = 0; i < GENERATED_KEM_VECTORS; i++) {
      vectors.add(
          kemVector(
              "generated",
              derive(KEM_FILE, "seed", i, 32),
              derive(KEM_FILE, "m", i, 32),
              derive(KEM_FILE, "sk_e", i, 32)));
    }
    root.add("vectors", vectors);
    root.addProperty(
        "errors_input",
        "(F[0:offset] ‖ replace ‖ S)[0:length] with F = vectors[vector][field], 0 <= offset <="
            + " len(F) and S = F[offset + len(replace):] if offset + len(replace) < len(F), else"
            + " empty (S is the bytes of F after the replaced range, empty if the range ends at or"
            + " beyond the end of F); length <= offset + len(replace) + len(S)");
    root.add("errors", kemErrors(vectors.get(KEM_ERROR_BASE).getAsJsonObject()));
    return root;
  }

  /** The must-fail cases: each modifies {@code ek} or {@code ct} of vector KEM_ERROR_BASE. */
  private static JsonArray kemErrors(JsonObject base) {
    byte[] zero = new byte[X25519_LENGTH];
    byte[] order8 = HEX.parseHex(X25519_ORDER_8);
    byte[] ek = hex(base, "ek");
    // Coefficient 0 of ek_M's first polynomial (ByteEncode_12: byte 0 and the low nibble of byte
    // 1) set to q = 3329 = 0xd01, the high nibble of byte 1 (coefficient 1) kept.
    byte[] coefficientQ = {0x01, (byte) ((ek[1] & 0xF0) | 0x0D)};
    JsonArray errors = new JsonArray();
    errors.add(
        kemError(
            "encaps-ek-x-zero",
            "encapsulate",
            "ek",
            ML_KEM_CT_LENGTH,
            zero,
            KEM_LENGTH,
            "ek_X is the all-zero point (small order): ss_X = X25519(sk_E, ek_X) is all zero,"
                + " encapsulation must abort"));
    errors.add(
        kemError(
            "encaps-ek-x-order-8",
            "encapsulate",
            "ek",
            ML_KEM_CT_LENGTH,
            order8,
            KEM_LENGTH,
            "ek_X is a point of order 8: ss_X = X25519(sk_E, ek_X) is all zero,"
                + " encapsulation must abort"));
    for (String[] point : X25519_ZERO_OUTPUT) {
      errors.add(
          kemError(
              "encaps-ek-x-" + point[0],
              "encapsulate",
              "ek",
              ML_KEM_CT_LENGTH,
              HEX.parseHex(point[1]),
              KEM_LENGTH,
              "ek_X = "
                  + point[1]
                  + ", "
                  + point[2]
                  + ": ss_X = X25519(sk_E, ek_X) is all zero, encapsulation must abort"));
    }
    errors.add(
        kemError(
            "encaps-ek-m-coefficient-q",
            "encapsulate",
            "ek",
            0,
            coefficientQ,
            KEM_LENGTH,
            "ek_M fails the FIPS 203 §7.2 modulus check: coefficient 0 of its first polynomial is"
                + " q = 3329 (ByteEncode_12, little-endian 12 bits), encapsulation must abort"));
    errors.add(
        kemError(
            "encaps-ek-1599",
            "encapsulate",
            "ek",
            0,
            new byte[0],
            KEM_LENGTH - 1,
            "length: ek is 1599 bytes, not 1600"));
    errors.add(
        kemError(
            "encaps-ek-1601",
            "encapsulate",
            "ek",
            KEM_LENGTH,
            new byte[1],
            KEM_LENGTH + 1,
            "length: ek is 1601 bytes (one 00 byte appended), not 1600"));
    errors.add(
        kemError(
            "decaps-ct-x-zero",
            "decapsulate",
            "ct",
            ML_KEM_CT_LENGTH,
            zero,
            KEM_LENGTH,
            "ct_X is the all-zero point (small order): ss_X = X25519(sk_X, ct_X) is all zero,"
                + " decapsulation must abort"));
    errors.add(
        kemError(
            "decaps-ct-x-order-8",
            "decapsulate",
            "ct",
            ML_KEM_CT_LENGTH,
            order8,
            KEM_LENGTH,
            "ct_X is a point of order 8: ss_X = X25519(sk_X, ct_X) is all zero,"
                + " decapsulation must abort"));
    for (String[] point : X25519_ZERO_OUTPUT) {
      errors.add(
          kemError(
              "decaps-ct-x-" + point[0],
              "decapsulate",
              "ct",
              ML_KEM_CT_LENGTH,
              HEX.parseHex(point[1]),
              KEM_LENGTH,
              "ct_X = "
                  + point[1]
                  + ", "
                  + point[2]
                  + ": ss_X = X25519(sk_X, ct_X) is all zero, decapsulation must abort"));
    }
    errors.add(
        kemError(
            "decaps-ct-1599",
            "decapsulate",
            "ct",
            0,
            new byte[0],
            KEM_LENGTH - 1,
            "length: ct is 1599 bytes, not 1600"));
    errors.add(
        kemError(
            "decaps-ct-1601",
            "decapsulate",
            "ct",
            KEM_LENGTH,
            new byte[1],
            KEM_LENGTH + 1,
            "length: ct is 1601 bytes (one 00 byte appended), not 1600"));
    return errors;
  }

  private static JsonObject kemError(
      String name,
      String operation,
      String field,
      int offset,
      byte[] replace,
      int length,
      String reason) {
    JsonObject c = new JsonObject();
    c.addProperty("name", name);
    c.addProperty("operation", operation);
    c.addProperty("vector", KEM_ERROR_BASE);
    c.addProperty("field", field);
    c.addProperty("offset", offset);
    c.addProperty("replace", HEX.formatHex(replace));
    c.addProperty("length", length);
    c.addProperty("expect", "error");
    c.addProperty("reason", reason);
    return c;
  }

  private static JsonObject flipDescription(int index, int mask) {
    JsonObject flip = new JsonObject();
    flip.addProperty("index", index);
    flip.addProperty("xor", String.format("%02x", mask));
    return flip;
  }

  private static JsonObject kemVector(String source, byte[] seed, byte[] m, byte[] skE)
      throws GeneralSecurityException {
    BcMlKem1024X25519 kem = new BcMlKem1024X25519();
    KeyPair keys = kem.deriveKeyPair(seed, NO_LABEL);
    FixedDraws draws = new FixedDraws(m, skE);
    Encapsulation enc =
        new BcMlKem1024X25519(draws).encapsulate(kem.publicKey(keys.publicKey().bytes()));
    if (!draws.exhausted()) {
      throw new AssertionError("encapsulation must draw m then sk_e");
    }
    byte[] ct = enc.ciphertext();
    byte[] ctBad = flip(ct, CT_BAD_INDEX, CT_BAD_MASK);
    byte[] ctBadX = flip(ct, CT_BAD_X_INDEX, CT_BAD_X_MASK);

    byte[] ek = keys.publicKey().bytes();
    byte[] ekX = Arrays.copyOfRange(ek, ML_KEM_CT_LENGTH, KEM_LENGTH);

    JsonObject v = new JsonObject();
    v.addProperty("source", source);
    v.addProperty("seed", HEX.formatHex(seed));
    v.addProperty("e", HEX.formatHex(shake256(seed, 96)));
    v.addProperty("m", HEX.formatHex(m));
    v.addProperty("sk_e", HEX.formatHex(skE));
    v.addProperty("ek", HEX.formatHex(ek));
    v.addProperty("ek_x", HEX.formatHex(ekX));
    v.addProperty("ct", HEX.formatHex(ct));
    v.addProperty("ss_m", HEX.formatHex(mlKemSecret(ek, m)));
    v.addProperty("ss_x", HEX.formatHex(x25519(skE, ekX)));
    v.addProperty("ss", HEX.formatHex(enc.sharedSecret()));
    v.addProperty("ct_bad", HEX.formatHex(ctBad));
    v.addProperty("ss_bad", HEX.formatHex(kem.decapsulate(keys.privateKey(), ctBad)));
    v.addProperty("ct_bad_x", HEX.formatHex(ctBadX));
    v.addProperty("ss_bad_x", HEX.formatHex(kem.decapsulate(keys.privateKey(), ctBadX)));
    return v;
  }

  /** The members of a set, each signer deterministic (ML-DSA-87 with {@code rnd} = 32 zeros). */
  private static List<SignatureSet.Member> deterministicMembers(String setName) {
    List<SignatureSet.Member> members = new ArrayList<>();
    BcEd25519 ed25519 = new BcEd25519();
    members.add(new SignatureSet.Member(ed25519, ed25519));
    if (setName.equals("S-H")) {
      members.add(new SignatureSet.Member(new BcMlDsa87(new ZeroRandom()), new BcMlDsa87()));
    }
    return members;
  }

  private static SignatureSet deterministicSet(String setName) {
    return new SignatureSet(setName, deterministicMembers(setName));
  }

  /** The set as the node registers it (StandardSuites): production adapters, hedged signing. */
  private static SignatureSet productionSet(String setName) {
    BcEd25519 ed25519 = new BcEd25519();
    BcMlDsa87 mlDsa87 = new BcMlDsa87();
    return switch (setName) {
      case "S-C" -> new SignatureSet("S-C", List.of(new SignatureSet.Member(ed25519, ed25519)));
      case "S-H" ->
          new SignatureSet(
              "S-H",
              List.of(
                  new SignatureSet.Member(ed25519, ed25519),
                  new SignatureSet.Member(mlDsa87, mlDsa87)));
      default -> throw new AssertionError("no vectors for set " + setName);
    };
  }

  /** One signing party of a case: keys per member, derived from the file, field and case index. */
  private record Party(Map<AlgId, KeyPair> keys, Map<AlgId, byte[]> seeds) {

    static Party of(String file, String setName, int index) {
      Map<AlgId, KeyPair> keys = new LinkedHashMap<>();
      Map<AlgId, byte[]> seeds = new LinkedHashMap<>();
      for (SignatureSet.Member member : deterministicMembers(setName)) {
        String field = member.algId().equals(AlgId.of(ED25519)) ? "ed25519-seed" : "ml-dsa-87-xi";
        byte[] seed = derive(file, field, index, 32);
        seeds.put(member.algId(), seed);
        keys.put(member.algId(), adapter(member.algId()).deriveKeyPair(seed, NO_LABEL));
      }
      return new Party(keys, seeds);
    }

    Map<AlgId, PrivateKey> privateKeys() {
      Map<AlgId, PrivateKey> privateKeys = new LinkedHashMap<>();
      keys.forEach((algId, pair) -> privateKeys.put(algId, pair.privateKey()));
      return privateKeys;
    }
  }

  private static JsonObject signatureFile(String setName, String file)
      throws GeneralSecurityException {
    SignatureSet set = deterministicSet(setName);
    SignatureSet other = deterministicSet(setName.equals("S-H") ? "S-C" : "S-H");
    JsonObject root = new JsonObject();
    root.addProperty("formatVersion", 1);
    root.addProperty("set", setName);
    root.addProperty("encoding", SignatureSet.ENCODING);
    JsonArray algIds = new JsonArray();
    set.algIds().forEach(algId -> algIds.add(idHex(algId)));
    root.add("algIds", algIds);
    root.addProperty("derivation", DERIVATION);
    root.addProperty(
        "signing",
        setName.equals("S-H")
            ? "Ed25519 RFC 8032 (deterministic); ML-DSA-87 FIPS 204 pure ML-DSA.Sign, empty ctx"
                + " (M' = 00 ‖ 00 ‖ signedBytes), rnd = 0^32"
            : "Ed25519 RFC 8032 (deterministic)");
    JsonArray cases = new JsonArray();
    int index = 0;

    // Positive: empty context and message; a short context and message; the longest context.
    cases.add(validCase(set, file, index++, "valid-empty", 0, 0));
    cases.add(validCase(set, file, index++, "valid-context-and-message", 16, 100));
    cases.add(validCase(set, file, index++, "valid-max-context", 255, 33));

    // Negative cases, each built from a valid signature of its own party, context and message.
    {
      int i = index++;
      Party party = Party.of(file, setName, i);
      byte[] context = derive(file, "context", i, 16);
      byte[] message = derive(file, "message", i, 64);
      List<SignatureBlock.Entry> entries =
          new ArrayList<>(set.sign(party.privateKeys(), context, message).entries());
      entries.remove(entries.size() - 1);
      cases.add(
          signatureCase(
              set,
              "missing-entry",
              false,
              "the entry of the highest member AlgId is missing; every remaining entry is valid"
                  + " over signedBytes",
              party,
              context,
              message,
              entries));
    }
    {
      int i = index++;
      Party party = Party.of(file, setName, i);
      byte[] context = derive(file, "context", i, 16);
      byte[] message = derive(file, "message", i, 64);
      List<SignatureBlock.Entry> entries =
          new ArrayList<>(set.sign(party.privateKeys(), context, message).entries());
      int foreign = setName.equals("S-H") ? SLH_DSA_SHA2_256S : ML_DSA_87;
      entries.add(new SignatureBlock.Entry(AlgId.of(foreign), derive(file, "foreign", i, 64)));
      cases.add(
          signatureCase(
              set,
              "extra-foreign-entry",
              false,
              "all members signed validly, plus an entry for AlgId "
                  + String.format("%04x", foreign)
                  + " outside the set (64 derived bytes)",
              party,
              context,
              message,
              entries));
    }
    {
      int i = index++;
      Party party = Party.of(file, setName, i);
      byte[] signedContext = derive(file, "context", i, 16);
      byte[] context = derive(file, "other-context", i, 16);
      byte[] message = derive(file, "message", i, 64);
      List<SignatureBlock.Entry> entries =
          set.sign(party.privateKeys(), signedContext, message).entries();
      JsonObject c =
          signatureCase(
              set,
              "swapped-context",
              false,
              "every entry is valid over the signed bytes for signedContext, not over those for the"
                  + " presented context",
              party,
              context,
              message,
              entries);
      c.addProperty("signedContext", HEX.formatHex(signedContext));
      cases.add(c);
    }
    for (SignatureSet.Member member : set.members()) {
      int i = index++;
      Party party = Party.of(file, setName, i);
      byte[] context = derive(file, "context", i, 16);
      byte[] message = derive(file, "message", i, 64);
      List<SignatureBlock.Entry> entries = new ArrayList<>();
      for (SignatureBlock.Entry entry : set.sign(party.privateKeys(), context, message).entries()) {
        entries.add(
            entry.algId().equals(member.algId())
                ? new SignatureBlock.Entry(entry.algId(), flip(entry.signature(), 0, 0x01))
                : entry);
      }
      cases.add(
          signatureCase(
              set,
              "tampered-" + idHex(member.algId()),
              false,
              "byte 0 of the "
                  + idHex(member.algId())
                  + " signature XOR 01; every other entry is valid over signedBytes",
              party,
              context,
              message,
              entries));
    }
    {
      // The shared Ed25519 component taken from a valid block of the other set over the same
      // context and message with the same key: the signed id list differs, so it must fail.
      int i = index++;
      Party party = Party.of(file, setName, i);
      Map<AlgId, PrivateKey> otherKeys = new LinkedHashMap<>();
      for (AlgId algId : other.algIds()) {
        KeyPair pair =
            party.keys().containsKey(algId)
                ? party.keys().get(algId)
                : adapter(algId).deriveKeyPair(derive(file, "other-set-xi", i, 32), NO_LABEL);
        otherKeys.put(algId, pair.privateKey());
      }
      byte[] context = derive(file, "context", i, 16);
      byte[] message = derive(file, "message", i, 64);
      SignatureBlock foreignBlock = other.sign(otherKeys, context, message);
      List<SignatureBlock.Entry> entries = new ArrayList<>();
      for (SignatureBlock.Entry entry : set.sign(party.privateKeys(), context, message).entries()) {
        entries.add(
            entry.algId().equals(AlgId.of(ED25519)) ? foreignBlock.entries().get(0) : entry);
      }
      JsonObject c =
          signatureCase(
              set,
              "cross-set-component",
              false,
              "the 0201 entry is a valid Ed25519 signature by the same key over otherSignedBytes"
                  + " (same context and message, the "
                  + other.name()
                  + " id list), not over signedBytes",
              party,
              context,
              message,
              entries);
      c.addProperty(
          "otherSignedBytes", HEX.formatHex(signedBytes(other.algIds(), context, message)));
      cases.add(c);
    }
    {
      // Structurally malformed blocks: every entry is a valid signature, the list itself is not.
      int i = index++;
      Party party = Party.of(file, setName, i);
      byte[] context = derive(file, "context", i, 16);
      byte[] message = derive(file, "message", i, 64);
      List<SignatureBlock.Entry> entries =
          new ArrayList<>(set.sign(party.privateKeys(), context, message).entries());
      entries.add(1, entries.get(0));
      JsonObject c =
          signatureCase(
              set,
              "duplicate-entry",
              false,
              "two entries for AlgId 0201, both the same valid signature over signedBytes; a block"
                  + " must name each AlgId at most once",
              party,
              context,
              message,
              entries);
      c.addProperty("expect", "malformed");
      cases.add(c);
    }
    if (set.members().size() > 1) {
      // Length n, but the duplicate stands in for the last member: no signature of that member.
      int i = index++;
      Party party = Party.of(file, setName, i);
      byte[] context = derive(file, "context", i, 16);
      byte[] message = derive(file, "message", i, 64);
      List<SignatureBlock.Entry> entries =
          new ArrayList<>(set.sign(party.privateKeys(), context, message).entries());
      AlgId replaced = entries.get(entries.size() - 1).algId();
      entries.set(entries.size() - 1, entries.get(0));
      JsonObject c =
          signatureCase(
              set,
              "duplicate-replaces-member",
              false,
              "the block has n = "
                  + entries.size()
                  + " entries, but the last is a second copy of the "
                  + idHex(entries.get(0).algId())
                  + " entry (the same valid signature over signedBytes) instead of the "
                  + idHex(replaced)
                  + " entry; a block must name each AlgId at most once, so it is rejected before"
                  + " any signature check even though its length is n and every entry verifies"
                  + " (accepting it would drop "
                  + idHex(replaced)
                  + ")",
              party,
              context,
              message,
              entries);
      c.addProperty("expect", "malformed");
      cases.add(c);
    }
    if (set.members().size() > 1) {
      int i = index++;
      Party party = Party.of(file, setName, i);
      byte[] context = derive(file, "context", i, 16);
      byte[] message = derive(file, "message", i, 64);
      List<SignatureBlock.Entry> entries =
          new ArrayList<>(set.sign(party.privateKeys(), context, message).entries());
      Collections.reverse(entries);
      JsonObject c =
          signatureCase(
              set,
              "unsorted-entries",
              false,
              "the entries are in descending AlgId order, each a valid signature over"
                  + " signedBytes; a block must be strictly ascending",
              party,
              context,
              message,
              entries);
      c.addProperty("expect", "malformed");
      cases.add(c);
    }
    for (SignatureSet.Member member : set.members()) {
      int i = index++;
      Party party = Party.of(file, setName, i);
      byte[] context = derive(file, "context", i, 16);
      byte[] message = derive(file, "message", i, 64);
      List<SignatureBlock.Entry> entries = new ArrayList<>();
      for (SignatureBlock.Entry entry : set.sign(party.privateKeys(), context, message).entries()) {
        entries.add(
            entry.algId().equals(member.algId())
                ? new SignatureBlock.Entry(
                    entry.algId(), Arrays.copyOf(entry.signature(), entry.signature().length + 1))
                : entry);
      }
      int length = member.signer().signatureLength();
      cases.add(
          signatureCase(
              set,
              "wrong-length-" + idHex(member.algId()),
              false,
              "the "
                  + idHex(member.algId())
                  + " signature is "
                  + (length + 1)
                  + " bytes, not "
                  + length
                  + ": the valid signature followed by one 00 byte; every other entry is valid"
                  + " over signedBytes",
              party,
              context,
              message,
              entries));
    }
    root.add("cases", cases);
    return root;
  }

  private static JsonObject validCase(
      SignatureSet set, String file, int i, String name, int contextLength, int messageLength)
      throws GeneralSecurityException {
    Party party = Party.of(file, set.name(), i);
    byte[] context = derive(file, "context", i, contextLength);
    byte[] message = derive(file, "message", i, messageLength);
    return signatureCase(
        set,
        name,
        true,
        "every member signed the signed bytes",
        party,
        context,
        message,
        set.sign(party.privateKeys(), context, message).entries());
  }

  private static JsonObject signatureCase(
      SignatureSet set,
      String name,
      boolean valid,
      String reason,
      Party party,
      byte[] context,
      byte[] message,
      List<SignatureBlock.Entry> entries) {
    JsonObject c = new JsonObject();
    c.addProperty("name", name);
    c.addProperty("valid", valid);
    c.addProperty("expect", valid ? "valid" : "invalid");
    c.addProperty("reason", reason);
    c.addProperty("context", HEX.formatHex(context));
    c.addProperty("message", HEX.formatHex(message));
    JsonArray members = new JsonArray();
    for (AlgId algId : set.algIds()) {
      JsonObject member = new JsonObject();
      member.addProperty("algId", idHex(algId));
      member.addProperty("seed", HEX.formatHex(party.seeds().get(algId)));
      member.addProperty("publicKey", HEX.formatHex(party.keys().get(algId).publicKey().bytes()));
      members.add(member);
    }
    c.add("members", members);
    c.addProperty("signedBytes", HEX.formatHex(signedBytes(set.algIds(), context, message)));
    JsonArray block = new JsonArray();
    for (SignatureBlock.Entry entry : entries) {
      JsonObject e = new JsonObject();
      e.addProperty("algId", idHex(entry.algId()));
      e.addProperty("signature", HEX.formatHex(entry.signature()));
      block.add(e);
    }
    c.add("block", block);
    return c;
  }

  // ================================================================ helpers

  /**
   * {@code rp-sig-v1} built here from the SPEC text, independently of {@link SignatureSet}: {@code
   * "rp-sig-v1" ‖ u8(len(ctx)) ‖ ctx ‖ u16(n) ‖ u16(id_1) … u16(id_n) ‖ message}.
   */
  static byte[] signedBytes(List<AlgId> algIds, byte[] context, byte[] message) {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    out.writeBytes("rp-sig-v1".getBytes(StandardCharsets.US_ASCII));
    out.write(context.length);
    out.writeBytes(context);
    out.write(algIds.size() >> 8);
    out.write(algIds.size());
    for (AlgId algId : algIds) {
      out.writeBytes(HEX.parseHex(idHex(algId)));
    }
    out.writeBytes(message);
    return out.toByteArray();
  }

  /** {@code SHAKE256(ASCII(DERIVATION_PREFIX + file + "/" + field + "/" + index), length)}. */
  static byte[] derive(String file, String field, int index, int length) {
    byte[] input =
        (DERIVATION_PREFIX + file + "/" + field + "/" + index).getBytes(StandardCharsets.US_ASCII);
    SHAKEDigest shake = new SHAKEDigest(256);
    shake.update(input, 0, input.length);
    byte[] out = new byte[length];
    if (length > 0) {
      shake.doFinal(out, 0, length);
    }
    return out;
  }

  static byte[] shake256(byte[] input, int length) {
    SHAKEDigest shake = new SHAKEDigest(256);
    shake.update(input, 0, input.length);
    byte[] out = new byte[length];
    shake.doFinal(out, 0, length);
    return out;
  }

  /** {@code ss_M}: BouncyCastle's ML-KEM-1024 encapsulation to {@code ek_M} with message m. */
  private static byte[] mlKemSecret(byte[] ek, byte[] m) {
    MLKEMPublicKeyParameters ekM =
        new MLKEMPublicKeyParameters(
            MLKEMParameters.ml_kem_1024, Arrays.copyOfRange(ek, 0, ML_KEM_CT_LENGTH));
    return new MLKEMGenerator(new FixedDraws(m)).generateEncapsulated(ekM).getSecret();
  }

  /** Raw RFC 7748 X25519, no zero check. */
  private static byte[] x25519(byte[] scalar, byte[] point) {
    byte[] out = new byte[X25519_LENGTH];
    X25519.scalarMult(scalar, 0, point, 0, out, 0);
    return out;
  }

  private static byte[] x25519Base(byte[] scalar) {
    byte[] out = new byte[X25519_LENGTH];
    X25519.scalarMultBase(scalar, 0, out, 0);
    return out;
  }

  /** {@code SHA3-256(ss_M ‖ ss_X ‖ ct ‖ ek ‖ Label)}, with ct = ct_M ‖ ct_X, ek = ek_M ‖ ek_X. */
  private static byte[] combine(byte[] ssM, byte[] ssX, byte[] ct, byte[] ek) {
    SHA3Digest sha3 = new SHA3Digest(256);
    byte[] label = "rp-MLKEM1024-X25519-UG-v1".getBytes(StandardCharsets.US_ASCII);
    for (byte[] part : new byte[][] {ssM, ssX, ct, ek, label}) {
      sha3.update(part, 0, part.length);
    }
    byte[] out = new byte[32];
    sha3.doFinal(out, 0);
    return out;
  }

  /**
   * {@code (base[0:offset] ‖ replace ‖ suffix)[0:length]}, suffix = the bytes of base after the
   * replaced range, empty if that range ends at or beyond the end of base.
   */
  private static byte[] patch(byte[] base, int offset, byte[] replace, int length) {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    out.write(base, 0, offset);
    out.writeBytes(replace);
    int rest = offset + replace.length;
    if (rest < base.length) {
      out.write(base, rest, base.length - rest);
    }
    return Arrays.copyOf(out.toByteArray(), length);
  }

  private static byte[] flip(byte[] bytes, int index, int mask) {
    byte[] copy = bytes.clone();
    copy[index] ^= (byte) mask;
    return copy;
  }

  private static String idHex(AlgId algId) {
    for (int value : new int[] {ED25519, ML_DSA_87, SLH_DSA_SHA2_256S}) {
      if (AlgId.of(value).equals(algId)) {
        return String.format("%04x", value);
      }
    }
    throw new AssertionError("no vectors for " + algId);
  }

  private static AlgId id(String hex) {
    return AlgId.of(Integer.parseInt(hex, 16));
  }

  private static List<AlgId> ids(JsonArray array) {
    List<AlgId> ids = new ArrayList<>();
    array.forEach(e -> ids.add(id(e.getAsString())));
    return ids;
  }

  /** Both halves of a set member's algorithm, production adapter. */
  private static SignerVerifier adapter(AlgId algId) {
    if (algId.equals(AlgId.of(ED25519))) {
      BcEd25519 ed = new BcEd25519();
      return new SignerVerifier(ed, ed);
    }
    if (algId.equals(AlgId.of(ML_DSA_87))) {
      BcMlDsa87 dsa = new BcMlDsa87();
      return new SignerVerifier(dsa, dsa);
    }
    throw new AssertionError("no adapter for " + algId);
  }

  private record SignerVerifier(Signer signer, Verifier verifier) {
    KeyPair deriveKeyPair(byte[] seed, byte[] label) {
      return signer.deriveKeyPair(seed, label);
    }

    boolean verify(PublicKey key, byte[] message, byte[] signature) {
      return verifier.verify(key, message, signature);
    }
  }

  static String render(JsonObject root) {
    return GSON.toJson(root) + "\n";
  }

  static JsonObject parse(String file) {
    return JsonParser.parseString(resource(file)).getAsJsonObject();
  }

  static String resource(String file) {
    String path = "/" + RESOURCE_DIR + "/" + file;
    try (InputStream in = CrossLanguageVectorsTest.class.getResourceAsStream(path)) {
      if (in == null) {
        throw new AssertionError(
            path + " is missing; generate it with -D" + WRITE_PROPERTY + "=true");
      }
      return new String(in.readAllBytes(), StandardCharsets.UTF_8);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static List<JsonObject> s1Vectors() {
    try (InputStream in = CrossLanguageVectorsTest.class.getResourceAsStream(S1_VECTORS)) {
      JsonObject root =
          JsonParser.parseString(new String(in.readAllBytes(), StandardCharsets.UTF_8))
              .getAsJsonObject();
      List<JsonObject> vectors = new ArrayList<>();
      root.getAsJsonArray("vectors").forEach(v -> vectors.add(v.getAsJsonObject()));
      return vectors;
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  static byte[] hex(JsonObject object, String field) {
    return HEX.parseHex(object.get(field).getAsString());
  }

  /** ML-DSA-87's hedging draw set to 32 zero bytes: FIPS 204's deterministic variant. */
  private static final class ZeroRandom extends SecureRandom {
    private static final long serialVersionUID = 1L;

    @Override
    public void nextBytes(byte[] bytes) {
      Arrays.fill(bytes, (byte) 0);
    }
  }
}
