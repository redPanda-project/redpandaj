package im.redpanda.crypto.provider.bc;

import static im.redpanda.crypto.provider.bc.CrossLanguageVectorsTest.derive;
import static im.redpanda.crypto.provider.bc.CrossLanguageVectorsTest.hex;
import static im.redpanda.crypto.provider.bc.CrossLanguageVectorsTest.parse;
import static im.redpanda.crypto.provider.bc.CrossLanguageVectorsTest.render;
import static im.redpanda.crypto.provider.bc.IdentityVectorsTest.array;
import static im.redpanda.crypto.provider.bc.IdentityVectorsTest.change;
import static im.redpanda.crypto.provider.bc.IdentityVectorsTest.edit;
import static im.redpanda.crypto.provider.bc.IdentityVectorsTest.header;
import static org.assertj.core.api.Assertions.assertThat;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.SignatureBlock;
import im.redpanda.crypto.policy.RootProfile;
import im.redpanda.crypto.policy.TrustedRoot;
import im.redpanda.crypto.policy.UpdateStatement;
import im.redpanda.crypto.policy.UpdateStatement.Artifact;
import im.redpanda.crypto.policy.UpdateVerifier;
import im.redpanda.crypto.proto.CryptoProtoCodec;
import im.redpanda.crypto.suite.CountingRootRegistry;
import im.redpanda.crypto.suite.RootPurpose;
import im.redpanda.crypto.suite.RootSignatureSet;
import im.redpanda.crypto.suite.SignatureSet;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.InvalidKeyException;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * The update vectors, {@code update-v2.json}. {@link CrossLanguageVectorsTest} checks the committed
 * file against {@link #generate()} for drift; this class verifies it through the production {@link
 * UpdateVerifier}.
 *
 * <p><b>All keys here are test keys</b>: the test testnet root of {@code policy.json}.
 */
class UpdateVectorsTest {

  static final String UPDATE_FILE = "update-v2.json";

  private static final HexFormat HEX = HexFormat.of();

  private static final int PROFILE = 0x8001;
  private static final int ED25519 = 0x0201;
  private static final int SLH_DSA = 0x0210;
  private static final long TIMESTAMP = 1_800_000_000_000L;

  /** One protobuf entry of a block: tag, length, then the {@code Signature} message. */
  private static final int ED25519_ENTRY = 2 + 3 + 2 + 64;

  private static final int SLH_DSA_ENTRY = 4 + 3 + 4 + 29792;

  // ================================================================ verification

  @Test
  void everyUpdateStatesTheBytesItsRootSigned() throws Exception {
    JsonObject root = parse(UPDATE_FILE);
    assertThat(root.get("formatVersion").getAsInt()).isEqualTo(1);
    UpdateVerifier verifier = verifier(root, new CountingRootRegistry(false));
    for (JsonElement element : root.getAsJsonArray("updates")) {
      JsonObject u = element.getAsJsonObject();
      String name = u.get("name").getAsString();
      byte[] digest = MessageDigest.getInstance("SHA-512").digest(hex(u, "file"));
      assertThat(hex(u, "digest")).as(name).isEqualTo(digest);
      assertThat(verifier.digest(hex(u, "file"))).as(name).isEqualTo(digest);
      byte[] signed =
          ByteBuffer.allocate(87)
              .put("rp-update-v2".getBytes(StandardCharsets.US_ASCII))
              .put((byte) u.get("artifact").getAsInt())
              .putShort((short) u.get("rootProfile").getAsInt())
              .putLong(u.get("timestamp").getAsLong())
              .put(digest)
              .array();
      assertThat(hex(u, "signedBytes")).as(name).isEqualTo(signed);
      assertThat(hex(u, "message"))
          .as(name)
          .isEqualTo(Arrays.copyOfRange(signed, 12, signed.length))
          .isEqualTo(statement(u).message());
    }
  }

  @Test
  void everyCaseHasItsOutcomeThroughTheVerifier() throws Exception {
    JsonObject root = parse(UPDATE_FILE);
    CountingRootRegistry counting = new CountingRootRegistry(false);
    UpdateVerifier verifier = verifier(root, counting);
    int accepted = 0;
    for (JsonElement element : root.getAsJsonArray("cases")) {
      JsonObject c = element.getAsJsonObject();
      String name = c.get("name").getAsString();
      byte[] block =
          edit(hex(root.getAsJsonObject("blocks"), c.get("block").getAsString()), edits(c));
      boolean valid = c.get("valid").getAsBoolean();
      counting.verified.clear();
      boolean result =
          Artifact.of(c.get("artifact").getAsInt()).isPresent()
              && verifier.verify(statement(c), block);
      assertThat(result).as(name).isEqualTo(valid);
      assertThat(counting.verified.stream().map(UpdateVectorsTest::wire).toList())
          .as(name)
          .isEqualTo(
              c.getAsJsonArray("verified").asList().stream().map(e -> e.getAsString()).toList());
      accepted += valid ? 1 : 0;
    }
    assertThat(accepted).isEqualTo(2);
  }

  private static JsonArray edits(JsonObject c) {
    return c.getAsJsonArray("edits");
  }

  private static String wire(AlgId id) {
    return String.format("%04x", CryptoProtoCodec.wireValue(id));
  }

  private static UpdateStatement statement(JsonObject json) {
    return new UpdateStatement(
        Artifact.of(json.get("artifact").getAsInt()).orElseThrow(),
        json.get("rootProfile").getAsInt(),
        json.get("timestamp").getAsLong(),
        hex(json, "digest"));
  }

  private static UpdateVerifier verifier(JsonObject root, CountingRootRegistry counting)
      throws InvalidKeyException {
    JsonObject json = root.getAsJsonObject("root");
    List<byte[]> keys =
        json.getAsJsonArray("members").asList().stream()
            .map(m -> hex(m.getAsJsonObject(), "publicKey"))
            .toList();
    return UpdateVerifier.of(
        counting.registry,
        new TrustedRoot(
            RootProfile.of(counting.registry, json.get("profileId").getAsInt(), keys),
            1,
            new byte[1]));
  }

  // ================================================================ generation

  static Map<String, String> generate() throws GeneralSecurityException {
    Map<AlgId, KeyPair> keys = PolicyVectorsTest.rootKeys(0);
    JsonObject root = header(UPDATE_FILE);
    root.addProperty(
        "warning",
        "TEST KEYS ONLY: the private keys are derived from public text; never trust this root"
            + " outside tests and the lab");
    root.add("root", rootJson(keys));

    JsonArray updates = new JsonArray();
    JsonObject blocks = new JsonObject();
    JsonObject jar = update("jar", Artifact.NODE_JAR, TIMESTAMP, 0);
    JsonObject apk = update("apk", Artifact.APK, TIMESTAMP + 1, 1);
    int index = 0;
    for (JsonObject u : List.of(jar, apk)) {
      updates.add(u);
      blocks.addProperty(
          u.get("name").getAsString(),
          HEX.formatHex(sign(keys, index++, RootPurpose.UPDATE, statement(u).message())));
    }
    blocks.addProperty(
        "jar-policy-prefix",
        HEX.formatHex(sign(keys, index, RootPurpose.POLICY, statement(jar).message())));
    root.add("updates", updates);
    root.add("blocks", blocks);
    root.add("cases", cases(jar, apk, hex(blocks, "jar")));

    Map<String, String> files = new LinkedHashMap<>();
    files.put(UPDATE_FILE, render(root));
    return files;
  }

  private static JsonObject rootJson(Map<AlgId, KeyPair> keys) {
    JsonObject json = new JsonObject();
    json.addProperty("name", "TEST testnet root");
    json.addProperty("profileId", PROFILE);
    JsonArray members = new JsonArray();
    keys.forEach(
        (algId, pair) -> {
          JsonObject member = new JsonObject();
          member.addProperty("algId", wire(algId));
          member.addProperty("publicKey", HEX.formatHex(pair.publicKey().bytes()));
          members.add(member);
        });
    json.add("members", members);
    return json;
  }

  private static JsonObject update(String name, Artifact artifact, long timestamp, int index) {
    byte[] file = derive(UPDATE_FILE, "file", index, 200);
    byte[] digest = new BcSha512().hash(file);
    UpdateStatement statement = new UpdateStatement(artifact, PROFILE, timestamp, digest);
    byte[] prefix = "rp-update-v2".getBytes(StandardCharsets.US_ASCII);
    byte[] message = statement.message();

    JsonObject json = new JsonObject();
    json.addProperty("name", name);
    json.addProperty("artifact", artifact.code());
    json.addProperty("rootProfile", PROFILE);
    json.addProperty("timestamp", timestamp);
    json.addProperty("file", HEX.formatHex(file));
    json.addProperty("digest", HEX.formatHex(digest));
    json.addProperty("message", HEX.formatHex(message));
    json.addProperty("signedBytes", HEX.formatHex(IdentityVectorsTest.concat(prefix, message)));
    return json;
  }

  private static byte[] sign(
      Map<AlgId, KeyPair> keys, int index, RootPurpose purpose, byte[] message)
      throws GeneralSecurityException {
    FixedDraws draws = new FixedDraws(derive(UPDATE_FILE, "slh-dsa-opt-rand", index, 32));
    BcEd25519 ed25519 = new BcEd25519();
    BcSlhDsaSha2256s slhDsa = new BcSlhDsaSha2256s(draws);
    RootSignatureSet set =
        new RootSignatureSet(
            PROFILE,
            "vectors",
            List.of(
                new SignatureSet.Member(ed25519, ed25519),
                new SignatureSet.Member(slhDsa, slhDsa)));
    Map<AlgId, PrivateKey> privateKeys = new LinkedHashMap<>();
    keys.forEach((algId, pair) -> privateKeys.put(algId, pair.privateKey()));
    SignatureBlock block = set.sign(privateKeys, purpose, message);
    if (!draws.exhausted()) {
      throw new AssertionError("the hedged signature draws once");
    }
    return CryptoProtoCodec.toProto(block).toByteArray();
  }

  private static JsonArray cases(JsonObject jar, JsonObject apk, byte[] block) {
    if (block.length != ED25519_ENTRY + SLH_DSA_ENTRY) {
      throw new AssertionError("unexpected block length " + block.length);
    }
    byte[] ed25519 = Arrays.copyOfRange(block, 0, ED25519_ENTRY);
    List<String> none = List.of();
    List<String> cheap = List.of("0201");
    List<String> both = List.of("0201", "0210");

    Cases c = new Cases(jar);
    c.add("jar", true, both, "the node JAR");
    c.of(apk).add("apk", true, both, "the APK");
    c.add(
        "unknown-field",
        false,
        none,
        "an unknown protobuf field after the signatures: not canonical",
        change(block.length, 0, HEX.parseHex("7a01aa")));
    c.add(
        "long-varint",
        false,
        none,
        "the alg_id of the Ed25519 entry as a varint of three bytes: not canonical",
        change(1, 1, HEX.parseHex("46")),
        change(3, 2, HEX.parseHex("818400")));
    c.add(
        "swapped-fields",
        false,
        none,
        "the Ed25519 entry with sig before alg_id: not canonical",
        change(2, 3, new byte[0]),
        change(ED25519_ENTRY, 0, HEX.parseHex("088104")));

    c.with("artifact", 2).add("other-artifact", false, cheap, "the JAR signature for the APK");
    c.with("artifact", 3).add("unknown-artifact", false, none, "3 names no artifact");
    c.with("rootProfile", 1)
        .add("other-profile", false, none, "a statement of a profile that is not the receiver's");
    c.with("timestamp", TIMESTAMP + 1).add("other-timestamp", false, cheap, "one later");
    byte[] digest = hex(jar, "digest");
    digest[63] ^= 1;
    c.with("digest", HEX.formatHex(digest))
        .add("other-digest", false, cheap, "the last bit of the digest flipped");

    c.add(
        "slh-dsa-missing",
        false,
        none,
        "only the Ed25519 entry",
        change(ED25519_ENTRY, SLH_DSA_ENTRY, new byte[0]));
    c.add(
        "ed25519-missing",
        false,
        none,
        "only the SLH-DSA entry",
        change(0, ED25519_ENTRY, new byte[0]));
    c.add("empty-block", false, none, "no entry", change(0, block.length, new byte[0]));
    c.add(
        "swapped-order",
        false,
        none,
        "the Ed25519 entry behind the SLH-DSA entry",
        change(0, ED25519_ENTRY, new byte[0]),
        change(block.length, 0, ed25519));
    c.add(
        "duplicate-entry",
        false,
        none,
        "the Ed25519 entry twice",
        change(ED25519_ENTRY, 0, ed25519));
    c.add(
        "extra-entry",
        false,
        none,
        "a third entry of AlgId 7f01",
        change(block.length, 0, HEX.parseHex("0a08" + "0881fe01" + "1202" + "aaaa")));
    c.add(
        "tampered-ed25519",
        false,
        cheap,
        "byte 0 of the Ed25519 signature flipped",
        flip(block, ED25519_ENTRY - 64));
    c.add(
        "tampered-slh-dsa",
        false,
        both,
        "byte 0 of the SLH-DSA signature flipped",
        flip(block, block.length - 29792));
    c.add(
        "truncated",
        false,
        none,
        "the last byte cut off",
        change(block.length - 1, 1, new byte[0]));
    c.block("jar-policy-prefix")
        .add(
            "policy-prefix",
            false,
            cheap,
            "both members signed rp-policy-v1 and the message instead of rp-update-v2");
    return c.cases;
  }

  private static JsonObject flip(byte[] block, int offset) {
    return change(offset, 1, new byte[] {(byte) (block[offset] ^ 1)});
  }

  /** Cases that start from the JAR update unless {@code of}, {@code with} or {@code block} say. */
  private static final class Cases {
    private final JsonArray cases = new JsonArray();
    private final JsonObject jar;
    private JsonObject base;
    private String blockName;

    private Cases(JsonObject jar) {
      this.jar = jar;
      of(jar);
    }

    Cases of(JsonObject update) {
      base = update.deepCopy();
      blockName = update.get("name").getAsString();
      return this;
    }

    Cases with(String field, long value) {
      base.addProperty(field, value);
      return this;
    }

    Cases with(String field, String value) {
      base.addProperty(field, value);
      return this;
    }

    Cases block(String name) {
      blockName = name;
      return this;
    }

    void add(
        String name,
        boolean valid,
        List<String> verified,
        String description,
        JsonObject... edits) {
      JsonObject c = new JsonObject();
      c.addProperty("name", name);
      for (String field : List.of("artifact", "rootProfile", "timestamp", "digest")) {
        c.add(field, base.get(field));
      }
      c.addProperty("block", blockName);
      c.add("edits", array(edits));
      c.addProperty("valid", valid);
      JsonArray algIds = new JsonArray();
      verified.forEach(algIds::add);
      c.add("verified", algIds);
      c.addProperty("description", description);
      cases.add(c);
      of(jar);
    }
  }
}
