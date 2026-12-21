package im.redpanda.crypto.provider.bc;

import static org.assertj.core.api.Assertions.assertThat;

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
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.bouncycastle.crypto.digests.SHAKEDigest;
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

  private static final String S1_VECTORS = "/vectors/rp-mlkem1024-x25519/vectors.json";

  private static final HexFormat HEX = HexFormat.of();
  private static final Gson GSON =
      new GsonBuilder().setPrettyPrinting().disableHtmlEscaping().create();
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
    assertThat(total).isLessThan(300 * 1024);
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
      byte[] seed = hex(v, "seed");
      byte[] ek = hex(v, "ek");
      byte[] ct = hex(v, "ct");
      byte[] ss = hex(v, "ss");

      if (i < s1.size()) {
        JsonObject original = s1.get(i);
        assertThat(v.get("source").getAsString()).isEqualTo("S1");
        for (String field : List.of("seed", "m", "sk_e", "ek", "ct", "ss", "ct_bad", "ss_bad")) {
          assertThat(v.get(field).getAsString())
              .as(id + " " + field + " is the S1 value")
              .isEqualTo(original.get(field).getAsString());
        }
      } else {
        int index = i - s1.size();
        assertThat(v.get("source").getAsString()).isEqualTo("generated");
        assertThat(seed).isEqualTo(derive(KEM_FILE, "seed", index, 32));
        assertThat(hex(v, "m")).isEqualTo(derive(KEM_FILE, "m", index, 32));
        assertThat(hex(v, "sk_e")).isEqualTo(derive(KEM_FILE, "sk_e", index, 32));
      }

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
        SignatureBlock block = new SignatureBlock(entries);
        boolean valid = c.get("valid").getAsBoolean();
        assertThat(set.verify(publicKeys, context, message, block)).as(id).isEqualTo(valid);
        if (valid) {
          positive++;
          for (SignatureBlock.Entry entry : block.entries()) {
            assertThat(
                    adapter(entry.algId())
                        .verify(publicKeys.get(entry.algId()), signedBytes, entry.signature()))
                .as(id + " component " + entry.algId() + " over signedBytes")
                .isTrue();
          }
        } else {
          negative++;
        }
      }
      assertThat(positive).as(file).isGreaterThanOrEqualTo(2);
      assertThat(negative).as(file).isGreaterThanOrEqualTo(4);
    }
  }

  // ================================================================ generator

  static Map<String, String> generateAll() throws GeneralSecurityException {
    Map<String, String> files = new LinkedHashMap<>();
    files.put(KEM_FILE, render(kemFile()));
    files.put(SIG_S_H_FILE, render(signatureFile("S-H", SIG_S_H_FILE)));
    files.put(SIG_S_C_FILE, render(signatureFile("S-C", SIG_S_C_FILE)));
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
    return root;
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

    JsonObject v = new JsonObject();
    v.addProperty("source", source);
    v.addProperty("seed", HEX.formatHex(seed));
    v.addProperty("m", HEX.formatHex(m));
    v.addProperty("sk_e", HEX.formatHex(skE));
    v.addProperty("ek", HEX.formatHex(keys.publicKey().bytes()));
    v.addProperty("ct", HEX.formatHex(ct));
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
        "Ed25519 RFC 8032 (deterministic); ML-DSA-87 FIPS 204 pure, empty ctx, rnd = 0^32");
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
              "the entry of the highest member AlgId is missing",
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
                  + " outside the set",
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
      cases.add(
          signatureCase(
              set,
              "swapped-context",
              false,
              "the block was signed under the context "
                  + HEX.formatHex(signedContext)
                  + ", the case presents another one",
              party,
              context,
              message,
              entries));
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
              "byte 0 of the " + idHex(member.algId()) + " signature XOR 01",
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
      cases.add(
          signatureCase(
              set,
              "cross-set-component",
              false,
              "the 0201 entry is a valid Ed25519 signature by the same key over the same context"
                  + " and message, but from a "
                  + other.name()
                  + " block (another signed id list)",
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

  private static String render(JsonObject root) {
    return GSON.toJson(root) + "\n";
  }

  private static JsonObject parse(String file) {
    return JsonParser.parseString(resource(file)).getAsJsonObject();
  }

  private static String resource(String file) {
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

  private static byte[] hex(JsonObject object, String field) {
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
