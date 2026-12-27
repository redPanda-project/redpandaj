package im.redpanda.crypto.provider.bc;

import static im.redpanda.crypto.provider.bc.CrossLanguageVectorsTest.derive;
import static im.redpanda.crypto.provider.bc.CrossLanguageVectorsTest.hex;
import static im.redpanda.crypto.provider.bc.CrossLanguageVectorsTest.parse;
import static im.redpanda.crypto.provider.bc.CrossLanguageVectorsTest.render;
import static im.redpanda.crypto.provider.bc.CrossLanguageVectorsTest.resource;
import static im.redpanda.crypto.provider.bc.CrossLanguageVectorsTest.signedBytes;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.protobuf.ByteString;
import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.SignatureBlock;
import im.redpanda.crypto.Signer;
import im.redpanda.crypto.SuiteId;
import im.redpanda.crypto.identity.BundleContent;
import im.redpanda.crypto.identity.BundleException;
import im.redpanda.crypto.identity.BundleVerifier;
import im.redpanda.crypto.identity.CountingRegistry;
import im.redpanda.crypto.identity.Fingerprint;
import im.redpanda.crypto.identity.IdentityAnchor;
import im.redpanda.crypto.identity.ProofOfWork;
import im.redpanda.crypto.identity.SignedBundle;
import im.redpanda.crypto.identity.VerifiedBundle;
import im.redpanda.crypto.proto.CryptoProtoCodec;
import im.redpanda.crypto.proto.KeyBundle;
import im.redpanda.crypto.proto.MalformedCryptoMessageException;
import im.redpanda.crypto.proto.TypedKey;
import im.redpanda.crypto.suite.BundleLimits;
import im.redpanda.crypto.suite.Protocol24Suites;
import im.redpanda.crypto.suite.SignatureSet;
import im.redpanda.crypto.suite.SuiteRegistry;
import im.redpanda.identity.KademliaId;
import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.IntPredicate;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/**
 * The identity and key bundle vector files of SPEC-crypto-agility §3.1, §3.2 and §8.4 (format:
 * {@code crypto-vectors/README.md}). {@link CrossLanguageVectorsTest} writes them and checks them
 * for drift; this class generates their content and verifies it through the production classes.
 */
class IdentityVectorsTest {

  static final String FINGERPRINT_FILE = "identity-fingerprint.json";
  static final String BUNDLE_FILE = "key-bundle.json";

  private static final HexFormat HEX = HexFormat.of();
  private static final byte[] NO_LABEL = new byte[0];

  private static final int ED25519 = 0x0201;
  private static final int ML_DSA_87 = 0x0203;
  private static final int SLH_DSA = 0x0210;
  private static final int X25519 = 0x0181;

  /** An algorithm and a suite id that no build knows. */
  private static final int UNKNOWN_ALG = 0x7f01;

  private static final int UNKNOWN_SUITE = 0x7f02;

  /** Ed25519 keys of the right length that no verifier may accept. */
  private static final Map<String, String> INVALID_ED25519_KEYS = invalidEd25519Keys();

  private static Map<String, String> invalidEd25519Keys() {
    Map<String, String> keys = new LinkedHashMap<>();
    keys.put("off-curve", "02" + "00".repeat(31));
    // y = p + 3; the canonical encoding of the same point, y = 3, is a valid key
    keys.put("non-canonical", "f0" + "ff".repeat(30) + "7f");
    keys.put("small-order", "01" + "00".repeat(31));
    keys.put("small-order-8", "26e8958fc2b227b045c3f489f2ef98f0d5dfac05d3c63339b13802886d53fc05");
    return keys;
  }

  private static String describe(String kind) {
    return switch (kind) {
      case "off-curve" -> "y = 2, which is no point of the curve";
      case "non-canonical" -> "y = p + 3, the non-canonical encoding of the point with y = 3";
      case "small-order" -> "the neutral element, a point of small order";
      default -> "a point of order 8";
    };
  }

  private static final int ANCHORS = 3;
  private static final long NOW = 1_800_000_000L;
  private static final long NOT_AFTER = NOW + 10 * 24 * 60 * 60;
  private static final String CONTEXT = "key bundle";

  // ================================================================ verification

  @Test
  void identityFile_derivesAndRejectsThroughTheProductionClasses() throws Exception {
    JsonObject root = parse(FINGERPRINT_FILE);
    assertThat(root.get("formatVersion").getAsInt()).isEqualTo(1);
    SuiteRegistry registry = Protocol24Suites.registry();

    JsonArray anchors = root.getAsJsonArray("anchors");
    assertThat(anchors).hasSize(ANCHORS);
    for (JsonElement element : anchors) {
      JsonObject a = element.getAsJsonObject();
      List<PublicKey> keys = new ArrayList<>();
      for (JsonElement m : a.getAsJsonArray("members")) {
        JsonObject member = m.getAsJsonObject();
        AlgId algId = AlgId.of(Integer.parseInt(member.get("algId").getAsString(), 16));
        PublicKey key = signer(algId).deriveKeyPair(hex(member, "seed"), NO_LABEL).publicKey();
        assertThat(key.bytes()).isEqualTo(hex(member, "publicKey"));
        keys.add(key);
      }
      byte[] tlv = hex(a, "identityTlv");
      IdentityAnchor anchor = IdentityAnchor.decode(registry, tlv);
      assertThat(IdentityAnchor.of(registry, keys).tlv()).isEqualTo(tlv);
      byte[] fingerprint = hex(a, "fingerprint");
      assertThat(anchor.fingerprint().bytes())
          .isEqualTo(fingerprint)
          .isEqualTo(sha256(concat("rp-identity-v1".getBytes(StandardCharsets.US_ASCII), tlv)));
      assertThat(KademliaId.fromFingerprint(anchor.fingerprint()).getBytes())
          .isEqualTo(hex(a, "kademliaId"))
          .isEqualTo(Arrays.copyOf(fingerprint, 20));
      byte[] nonce = hex(a, "powNonce");
      assertThat(ProofOfWork.search(registry, anchor.fingerprint())).isEqualTo(nonce);
      byte[] hash = sha256(sha256(concat(fingerprint, nonce)));
      assertThat(hash).isEqualTo(hex(a, "powHash"));
      assertThat(hash[0]).isZero();
    }

    JsonArray errors = root.getAsJsonArray("errors");
    assertThat(errors).hasSize(12);
    for (JsonElement element : errors) {
      JsonObject c = element.getAsJsonObject();
      JsonObject anchor = anchors.get(c.get("anchor").getAsInt()).getAsJsonObject();
      byte[] input = edit(hex(anchor, "identityTlv"), c.getAsJsonArray("edits"));
      assertThatThrownBy(() -> IdentityAnchor.decode(registry, input))
          .as(c.get("name").getAsString())
          .isInstanceOfSatisfying(
              BundleException.class,
              e -> assertThat(e.reason().name()).isEqualTo(c.get("reason").getAsString()));
    }
  }

  @Test
  void bundleFile_everyCaseHasItsOutcomeThroughTheVerifier() throws Exception {
    JsonObject root = parse(BUNDLE_FILE);
    assertThat(root.get("formatVersion").getAsInt()).isEqualTo(1);
    CountingRegistry counting = CountingRegistry.real(limits());
    SuiteRegistry registry = counting.registry;
    JsonArray bundles = root.getAsJsonArray("bundles");
    for (JsonElement element : bundles) {
      JsonObject b = element.getAsJsonObject();
      byte[] bundle = hex(b, "bundle");
      SignedBundle signed = SignedBundle.decode(registry, hex(b, "signedBundle"));
      assertThat(signed.bundle()).isEqualTo(bundle);
      byte[] message =
          signedBytes(
              Protocol24Suites.nodeAnchorSet().algIds(),
              CONTEXT.getBytes(StandardCharsets.US_ASCII),
              bundle);
      assertThat(HEX.formatHex(message)).startsWith(b.get("signedBytesPrefix").getAsString());
      assertThat(sha256(message)).isEqualTo(hex(b, "signedBytesSha256"));
    }

    int accepted = 0;
    int rejected = 0;
    for (JsonElement element : root.getAsJsonArray("cases")) {
      JsonObject c = element.getAsJsonObject();
      String name = c.get("name").getAsString();
      JsonObject base = bundles.get(c.get("bundle").getAsInt()).getAsJsonObject();
      byte[] wire = edit(hex(base, "signedBundle"), c.getAsJsonArray("edits"));
      long now = c.get("now").getAsLong();
      // the operational set of the README; rule (c) itself is the policy's
      List<AlgId> operational = List.of(AlgId.of(ED25519), AlgId.of(ML_DSA_87));
      BundleVerifier verifier = new BundleVerifier(registry, () -> now, operational::equals);
      counting.verified.clear();
      if (c.get("expect").getAsString().equals("accept")) {
        VerifiedBundle verified = verifier.verify(wire);
        BundleContent content = verified.content();
        assertThat(content.bytes()).as(name).isEqualTo(hex(base, "bundle"));
        assertThat(verified.fingerprint().bytes()).as(name).isEqualTo(hex(base, "fingerprint"));
        assertThat(content.seq()).as(name).isEqualTo(base.get("seq").getAsLong());
        assertThat(content.notAfter()).as(name).isEqualTo(base.get("notAfter").getAsLong());
        assertThat(hexKeys(content.sigKeys()))
            .as(name)
            .isEqualTo(fileKeys(base.getAsJsonArray("sigKeys")));
        // only the kem key this build knows; an unknown suite id stays in the list
        assertThat(hexKeys(content.kemKeys()))
            .as(name)
            .isEqualTo(fileKeys(base.getAsJsonArray("kemKeys")).subList(0, 1));
        assertThat(content.suites())
            .as(name)
            .containsExactlyElementsOf(fileSuites(base.getAsJsonArray("suites")));
        // the envelope is encoded anew, so every accepted encoding ends up as the signed one
        assertThat(verified.signedBundle()).as(name).isEqualTo(hex(base, "signedBundle"));
        accepted++;
      } else {
        assertThat(c.get("expect").getAsString()).as(name).isEqualTo("reject");
        assertThatThrownBy(() -> verifier.verify(wire))
            .as(name)
            .isInstanceOfSatisfying(
                BundleException.class,
                e -> assertThat(e.reason().name()).isEqualTo(c.get("reason").getAsString()));
        assertThat(counting.verified.isEmpty())
            .as(name)
            .isEqualTo(c.get("beforeSignatures").getAsBoolean());
        rejected++;
      }
    }
    assertThat(accepted).isEqualTo(14);
    assertThat(rejected).isEqualTo(46);
  }

  @Test
  void bundleFile_theProofOfWorkCasesMissByExactlyOneRule() {
    JsonObject root = parse(BUNDLE_FILE);
    JsonObject base = root.getAsJsonArray("bundles").get(0).getAsJsonObject();
    byte[] fingerprint = hex(base, "fingerprint");
    // the last edit of each case writes the pow_nonce (field, then bare bytes)
    byte[] shortField = lastInsert(root, "pow-nonce-short");
    byte[] shortNonce = Arrays.copyOfRange(shortField, 2, shortField.length);
    assertThat(shortNonce).hasSize(limits().powNonceLength() - 1);
    assertThat(powZeroBits(fingerprint, shortNonce))
        .isGreaterThanOrEqualTo(limits().powLeadingZeroBits());
    byte[] missed = lastInsert(root, "proof-of-work-missed");
    assertThat(missed).hasSize(limits().powNonceLength());
    assertThat(powZeroBits(fingerprint, missed)).isEqualTo(limits().powLeadingZeroBits() - 1);
  }

  /** The accepting side of the size limit; not a case because of its size in the file. */
  @Test
  void bundleFile_aSignedBundleOfExactlyTheMaximumSizeIsAccepted() throws Exception {
    JsonObject base = parse(BUNDLE_FILE).getAsJsonArray("bundles").get(0).getAsJsonObject();
    byte[] wire = hex(base, "signedBundle");
    // tag and three length bytes of an unknown field 15
    int padding = limits().maxSignedBundleBytes() - wire.length - 4;
    byte[] padded = concat(wire, HEX.parseHex("7a"), varint(padding), new byte[padding]);
    assertThat(padded).hasSize(57344);
    BundleVerifier verifier =
        new BundleVerifier(Protocol24Suites.registry(), () -> NOW, keys -> true);
    assertThat(verifier.verify(padded).signedBundle()).isEqualTo(wire);
  }

  private static byte[] lastInsert(JsonObject root, String name) {
    for (JsonElement element : root.getAsJsonArray("cases")) {
      JsonObject c = element.getAsJsonObject();
      if (c.get("name").getAsString().equals(name)) {
        JsonArray edits = c.getAsJsonArray("edits");
        return hex(edits.get(edits.size() - 1).getAsJsonObject(), "insert");
      }
    }
    throw new AssertionError("no case " + name);
  }

  private static List<String> hexKeys(List<PublicKey> keys) {
    return keys.stream().map(key -> HEX.formatHex(key.bytes())).toList();
  }

  private static List<String> fileKeys(JsonArray entries) {
    return entries.asList().stream()
        .map(e -> e.getAsJsonObject().get("publicKey").getAsString())
        .toList();
  }

  private static List<SuiteId> fileSuites(JsonArray ids) {
    return ids.asList().stream()
        .map(e -> SuiteId.of(Integer.parseInt(e.getAsString(), 16)))
        .toList();
  }

  @Test
  void filesStayModest() {
    int total =
        resource(FINGERPRINT_FILE).getBytes(StandardCharsets.UTF_8).length
            + resource(BUNDLE_FILE).getBytes(StandardCharsets.UTF_8).length;
    assertThat(total).isLessThan(320 * 1024);
  }

  // ================================================================ generator

  static Map<String, String> generate() throws GeneralSecurityException {
    Map<String, String> files = new LinkedHashMap<>();
    files.put(FINGERPRINT_FILE, render(fingerprintFile()));
    files.put(BUNDLE_FILE, render(bundleFile()));
    return files;
  }

  /** The anchor keys of one identity, seeds derived from the file name and the index. */
  private record Anchor(
      Map<AlgId, byte[]> seeds, Map<AlgId, KeyPair> keys, IdentityAnchor anchor, byte[] nonce) {

    static Anchor of(int index) {
      SuiteRegistry registry = Protocol24Suites.registry();
      Map<AlgId, byte[]> seeds = new LinkedHashMap<>();
      Map<AlgId, KeyPair> keys = new LinkedHashMap<>();
      for (int id : new int[] {ED25519, ML_DSA_87, SLH_DSA}) {
        AlgId algId = AlgId.of(id);
        String field =
            switch (id) {
              case ED25519 -> "ed25519-seed";
              case ML_DSA_87 -> "ml-dsa-87-xi";
              default -> "slh-dsa-seed";
            };
        byte[] seed = derive(FINGERPRINT_FILE, field, index, signer(algId).seedLength());
        seeds.put(algId, seed);
        keys.put(algId, signer(algId).deriveKeyPair(seed, NO_LABEL));
      }
      IdentityAnchor anchor =
          IdentityAnchor.of(registry, keys.values().stream().map(KeyPair::publicKey).toList());
      return new Anchor(seeds, keys, anchor, ProofOfWork.search(registry, anchor.fingerprint()));
    }

    JsonArray members() {
      JsonArray members = new JsonArray();
      seeds.forEach(
          (algId, seed) -> {
            JsonObject member = new JsonObject();
            member.addProperty("algId", idHex(algId));
            member.addProperty("seed", HEX.formatHex(seed));
            member.addProperty("publicKey", HEX.formatHex(keys.get(algId).publicKey().bytes()));
            members.add(member);
          });
      return members;
    }
  }

  private static JsonObject fingerprintFile() {
    JsonObject root = header(FINGERPRINT_FILE);
    root.addProperty("powLeadingZeroBits", limits().powLeadingZeroBits());
    JsonArray anchors = new JsonArray();
    List<Anchor> derived = new ArrayList<>();
    for (int i = 0; i < ANCHORS; i++) {
      Anchor anchor = Anchor.of(i);
      derived.add(anchor);
      Fingerprint fingerprint = anchor.anchor().fingerprint();
      JsonObject a = new JsonObject();
      a.add("members", anchor.members());
      a.addProperty("identityTlv", HEX.formatHex(anchor.anchor().tlv()));
      a.addProperty("fingerprint", HEX.formatHex(fingerprint.bytes()));
      a.addProperty(
          "kademliaId", HEX.formatHex(KademliaId.fromFingerprint(fingerprint).getBytes()));
      a.addProperty("powNonce", HEX.formatHex(anchor.nonce()));
      a.addProperty(
          "powHash", HEX.formatHex(sha256(sha256(concat(fingerprint.bytes(), anchor.nonce())))));
      anchors.add(a);
    }
    root.add("anchors", anchors);
    root.add("errors", anchorErrors(derived.get(0)));
    return root;
  }

  /** Changes to the {@code identity_tlv} of anchor 0 that rules (a) and (b) reject. */
  private static JsonArray anchorErrors(Anchor anchor) {
    byte[] tlv = anchor.anchor().tlv();
    List<PublicKey> keys = anchor.anchor().keys();
    // entry = u16 alg_id || u16 len || key
    int first = 4 + keys.get(0).length();
    int second = first + 4 + keys.get(1).length();
    byte[] firstEntry = Arrays.copyOf(tlv, first);
    JsonArray errors = new JsonArray();
    errors.add(
        anchorError(
            "duplicate-entry",
            "ANCHOR_ORDER",
            "the Ed25519 entry twice",
            change(first, 0, firstEntry)));
    errors.add(
        anchorError(
            "unsorted-entries",
            "ANCHOR_ORDER",
            "the Ed25519 entry moved behind the ML-DSA-87 entry",
            change(0, first, new byte[0]),
            change(second, 0, firstEntry)));
    errors.add(
        anchorError(
            "unknown-algorithm",
            "ANCHOR_UNKNOWN_ALGORITHM",
            "the id of the last entry replaced by 7f01",
            change(second, 2, u16(UNKNOWN_ALG))));
    errors.add(
        anchorError(
            "set-without-slh-dsa",
            "ANCHOR_SET",
            "the SLH-DSA entry removed: no anchor set of the registry",
            change(second, tlv.length - second, new byte[0])));
    errors.add(
        anchorError(
            "set-ed25519-only",
            "ANCHOR_SET",
            "only the Ed25519 entry: no anchor set of the registry",
            change(first, tlv.length - first, new byte[0])));
    errors.add(
        anchorError(
            "trailing-byte",
            "ANCHOR_MALFORMED",
            "one 00 byte after the last entry",
            change(tlv.length, 0, new byte[1])));
    errors.add(
        anchorError(
            "length-beyond-end",
            "ANCHOR_MALFORMED",
            "the last byte missing",
            change(tlv.length - 1, 1, new byte[0])));
    errors.add(
        anchorError(
            "key-too-short",
            "ANCHOR_KEY",
            "the Ed25519 entry with a length of 31 and its last key byte removed",
            change(2, 2, u16(31)),
            change(first - 1, 1, new byte[0])));
    INVALID_ED25519_KEYS.forEach(
        (kind, key) ->
            errors.add(
                anchorError(
                    "anchor-key-" + kind,
                    "ANCHOR_KEY",
                    "the Ed25519 key replaced by " + describe(kind),
                    change(4, key.length() / 2, HEX.parseHex(key)))));
    return errors;
  }

  private static JsonObject anchorError(
      String name, String reason, String description, JsonObject... edits) {
    JsonObject c = new JsonObject();
    c.addProperty("name", name);
    c.addProperty("anchor", 0);
    c.add("edits", array(edits));
    c.addProperty("reason", reason);
    c.addProperty("description", description);
    return c;
  }

  private static JsonObject bundleFile() throws GeneralSecurityException {
    JsonObject root = header(BUNDLE_FILE);
    root.addProperty("context", HEX.formatHex(CONTEXT.getBytes(StandardCharsets.US_ASCII)));
    JsonArray bundles = new JsonArray();
    bundles.add(signedBundle(0, false));
    bundles.add(signedBundle(1, true));
    root.add("bundles", bundles);
    root.add("cases", bundleCases(bundles));
    return root;
  }

  /**
   * One signed bundle of anchor {@code index}; {@code withUnknown} adds what a later build may
   * send: a {@code kem_keys} entry and a suite id that no build knows, an unknown field, and a
   * {@code seq} that no double holds.
   */
  private static JsonObject signedBundle(int index, boolean withUnknown)
      throws GeneralSecurityException {
    SuiteRegistry registry = Protocol24Suites.registry();
    Anchor anchor = Anchor.of(index);

    JsonObject b = new JsonObject();
    b.add("anchorMembers", anchor.members());

    List<PublicKey> sigKeys = new ArrayList<>();
    JsonArray sigMembers = new JsonArray();
    for (int id : new int[] {ED25519, ML_DSA_87}) {
      AlgId algId = AlgId.of(id);
      byte[] seed = derive(BUNDLE_FILE, "sig-seed-" + idHex(algId), index, 32);
      PublicKey key = signer(algId).deriveKeyPair(seed, NO_LABEL).publicKey();
      sigKeys.add(key);
      sigMembers.add(member(algId, seed, key));
    }
    b.add("sigKeys", sigMembers);

    byte[] x25519Seed = derive(BUNDLE_FILE, "x25519-seed", index, 32);
    List<PublicKey> kemKeys = new ArrayList<>();
    kemKeys.add(
        registry
            .onionKeyAgreement(AlgId.of(X25519))
            .orElseThrow()
            .deriveKeyPair(x25519Seed, NO_LABEL)
            .publicKey());
    JsonArray kemMembers = new JsonArray();
    kemMembers.add(member(AlgId.of(X25519), x25519Seed, kemKeys.get(0)));
    List<SuiteId> suites = new ArrayList<>(List.of(SuiteId.of(0x0201), SuiteId.of(0x0202)));
    byte[] unknown = null;
    if (withUnknown) {
      unknown = derive(BUNDLE_FILE, "unknown-kem-key", index, 40);
      JsonObject entry = new JsonObject();
      entry.addProperty("algId", "7f01");
      entry.addProperty("publicKey", HEX.formatHex(unknown));
      kemMembers.add(entry);
      suites.add(SuiteId.of(UNKNOWN_SUITE));
    }
    b.add("kemKeys", kemMembers);
    JsonArray suiteIds = new JsonArray();
    suiteIds.add("0201");
    suiteIds.add("0202");
    if (withUnknown) {
      suiteIds.add("7f02");
    }
    b.add("suites", suiteIds);

    long seq = withUnknown ? (1L << 53) + 1 : NOW;
    byte[] bundle =
        BundleContent.encode(
                registry, anchor.anchor(), anchor.nonce(), seq, NOT_AFTER, sigKeys, kemKeys, suites)
            .bytes();
    if (unknown != null) {
      // no sender of this build publishes such a key, so it goes in through the proto
      KeyBundle message;
      try {
        message = CryptoProtoCodec.parseKeyBundle(bundle);
      } catch (MalformedCryptoMessageException e) {
        throw new AssertionError(e);
      }
      PublicKey key = new PublicKey(AlgId.of(UNKNOWN_ALG), unknown);
      bundle = message.toBuilder().addKemKeys(CryptoProtoCodec.toProto(key)).build().toByteArray();
      // the reserved field 8, ahead of seq: serializing the parsed message again would move it
      int beforeSeq = Field.at(bundle, Field.at(bundle, 0).end()).end();
      bundle =
          concat(
              Arrays.copyOf(bundle, beforeSeq),
              HEX.parseHex("4203aabbcc"),
              Arrays.copyOfRange(bundle, beforeSeq, bundle.length));
      // field 3 (seq) with wire type 2 and no bytes, behind the real one: unknown, not a 0
      bundle = concat(bundle, HEX.parseHex("1a00"));
    }

    byte[] mlDsaRnd = derive(BUNDLE_FILE, "ml-dsa-87-rnd", index, 32);
    byte[] slhDsaOptRand = derive(BUNDLE_FILE, "slh-dsa-opt-rand", index, 32);
    FixedDraws mlDsaDraws = new FixedDraws(mlDsaRnd);
    FixedDraws slhDsaDraws = new FixedDraws(slhDsaOptRand);
    BcEd25519 ed25519 = new BcEd25519();
    BcMlDsa87 mlDsa = new BcMlDsa87(mlDsaDraws);
    BcSlhDsaSha2256s slhDsa = new BcSlhDsaSha2256s(slhDsaDraws);
    SignatureSet set =
        new SignatureSet(
            anchor.anchor().signatureSet().name(),
            List.of(
                new SignatureSet.Member(ed25519, ed25519),
                new SignatureSet.Member(mlDsa, mlDsa),
                new SignatureSet.Member(slhDsa, slhDsa)));
    Map<AlgId, PrivateKey> privateKeys = new LinkedHashMap<>();
    anchor.keys().forEach((algId, pair) -> privateKeys.put(algId, pair.privateKey()));
    byte[] context = CONTEXT.getBytes(StandardCharsets.US_ASCII);
    SignatureBlock block = set.sign(privateKeys, context, bundle);
    if (!mlDsaDraws.exhausted() || !slhDsaDraws.exhausted()) {
      throw new AssertionError("each hedged signature draws once");
    }
    byte[] message = signedBytes(set.algIds(), context, bundle);

    b.addProperty("fingerprint", HEX.formatHex(anchor.anchor().fingerprint().bytes()));
    b.addProperty("powNonce", HEX.formatHex(anchor.nonce()));
    b.addProperty("seq", seq);
    b.addProperty("notAfter", NOT_AFTER);
    b.addProperty("mlDsaRnd", HEX.formatHex(mlDsaRnd));
    b.addProperty("slhDsaOptRand", HEX.formatHex(slhDsaOptRand));
    b.addProperty(
        "signedBytesPrefix", HEX.formatHex(Arrays.copyOf(message, message.length - bundle.length)));
    b.addProperty("signedBytesSha256", HEX.formatHex(sha256(message)));
    b.addProperty("bundle", HEX.formatHex(bundle));
    b.addProperty(
        "signedBundle",
        HEX.formatHex(SignedBundle.encode(Protocol24Suites.registry(), bundle, block)));
    return b;
  }

  private static JsonObject member(AlgId algId, byte[] seed, PublicKey key) {
    JsonObject member = new JsonObject();
    member.addProperty("algId", idHex(algId));
    member.addProperty("seed", HEX.formatHex(seed));
    member.addProperty("publicKey", HEX.formatHex(key.bytes()));
    return member;
  }

  private static JsonArray bundleCases(JsonArray bundles) {
    SuiteRegistry registry = Protocol24Suites.registry();
    JsonObject base = bundles.get(0).getAsJsonObject();
    byte[] wire = hex(base, "signedBundle");
    byte[] bundle = hex(base, "bundle");
    byte[] nonce = hex(base, "powNonce");

    // wire = 0a <len> bundle 12 <len> { 0a <len> { 08 <alg> 12 <len> sig } ... }
    Field signedBundle = Field.at(wire, 0);
    Field block = Field.at(wire, signedBundle.end());
    List<Field> entries = new ArrayList<>();
    for (int at = block.start(); at < block.end(); at = entries.get(entries.size() - 1).end()) {
      entries.add(Field.at(wire, at));
    }

    JsonArray cases = new JsonArray();
    cases.add(accept("valid", 0, NOW, "the bundle as signed"));
    cases.add(
        accept(
            "unknown-kem-key",
            1,
            NOW,
            "what a later build may send: an unknown kem_keys entry and suite id, an unknown"
                + " field 8 ahead of seq and 1a 00 (field 3, seq, with wire type 2) at the end of"
                + " the signed bytes, and seq = 2^53 + 1"));
    cases.add(accept("last-second", 0, NOT_AFTER - 1, "one second before not_after"));
    long latest = limits().maxLifetimeSeconds() + limits().notAfterToleranceSeconds();
    cases.add(
        accept(
            "latest-not-after",
            0,
            NOT_AFTER - latest,
            "not_after exactly lifetime + tolerance ahead"));
    cases.add(
        accept(
            "outer-unknown-field",
            0,
            NOW,
            "an unknown field 15 behind anchor_sigs: the outer encoding is not signed",
            change(wire.length, 0, HEX.parseHex("7a03aabbcc"))));
    byte[] padded = varint(bundle.length);
    padded[padded.length - 1] |= (byte) 0x80;
    cases.add(
        accept(
            "outer-long-varint",
            0,
            NOW,
            "the length of the bundle field as a varint with a superfluous 00 byte",
            change(1, signedBundle.start() - 1, concat(padded, new byte[1]))));

    Field first = entries.get(0);
    cases.add(
        accept(
            "outer-wire-type-mismatch",
            0,
            NOW,
            "0a 00 (field 1 with wire type 2) at the end of the first Signature: unknown to a"
                + " reader, so alg_id keeps its value",
            blockLength(block, block.end() - block.start() + 2),
            change(first.at() + 1, 1, varint(first.end() - first.start() + 2)),
            change(first.end(), 0, HEX.parseHex("0a00"))));

    Field firstId = Field.at(wire, first.start());
    byte[] highId = varint((1L << 32) + firstId.value());
    int oldIdLength = firstId.end() - first.start() - 1;
    int grown = highId.length - oldIdLength;
    cases.add(
        accept(
            "outer-id-high-bits",
            0,
            NOW,
            "2^32 added to alg_id of the first Signature: the low 32 bits of the varint count",
            blockLength(block, block.end() - block.start() + grown),
            change(first.at() + 1, 1, varint(first.end() - first.start() + grown)),
            change(first.start() + 1, oldIdLength, highId)));
    cases.add(
        accept(
            "outer-length-high-bits",
            0,
            NOW,
            "2^32 added to the length of the bundle field: the low 32 bits of the varint count",
            change(1, signedBundle.start() - 1, varint((1L << 32) + bundle.length))));
    cases.add(
        accept(
            "outer-tag-high-bits",
            0,
            NOW,
            "2^32 added to the tag of the bundle field: the low 32 bits of the varint count",
            change(0, 1, varint((1L << 32) + wire[0]))));
    cases.add(
        accept(
            "outer-bundle-twice",
            0,
            NOW,
            "an empty bundle field ahead of the real one: the last occurrence counts",
            change(0, 0, HEX.parseHex("0a00"))));
    cases.add(
        accept(
            "outer-group",
            0,
            NOW,
            "an unknown field 15 as a group behind anchor_sigs",
            change(wire.length, 0, HEX.parseHex("7b08017c"))));
    cases.add(
        accept(
            "outer-groups-100",
            0,
            NOW,
            "100 nested groups of the unknown field 15 behind anchor_sigs",
            change(wire.length, 0, nestedGroups(100))));
    int secondEntry = entries.get(1).at();
    cases.add(
        accept(
            "outer-signatures-split",
            0,
            NOW,
            "the first entry in one anchor_sigs field, the others in a second: one list",
            blockLength(block, secondEntry - block.start()),
            change(secondEntry, 0, concat(HEX.parseHex("12"), varint(block.end() - secondEntry)))));
    envelopeRejects(cases, wire.length);

    for (Field entry : entries) {
      Field id = Field.at(wire, entry.start());
      Field signature = Field.at(wire, id.end());
      String algId = String.format("%04x", id.value());
      int last = signature.end() - 1;
      cases.add(
          reject(
              "damaged-signature-" + algId,
              NOW,
              "ANCHOR_SIGNATURE",
              "the last byte of the " + algId + " signature XOR 01",
              change(last, 1, new byte[] {(byte) (wire[last] ^ 1)})));
    }
    Field lastEntry = entries.get(entries.size() - 1);
    int blockLength = block.end() - block.start();
    cases.add(
        reject(
            "missing-signature",
            NOW,
            "ANCHOR_SIGNATURE_SHAPE",
            "the SLH-DSA entry removed",
            blockLength(block, blockLength - (lastEntry.end() - lastEntry.at())),
            change(lastEntry.at(), lastEntry.end() - lastEntry.at(), new byte[0])));
    // Signature { alg_id = 0x7f01, sig = 64 bytes } as one more entry of the block
    byte[] extra =
        concat(
            HEX.parseHex("0a4608"),
            varint(UNKNOWN_ALG),
            HEX.parseHex("1240"),
            derive(BUNDLE_FILE, "extra-signature", 0, 64));
    cases.add(
        reject(
            "extra-signature",
            NOW,
            "ANCHOR_SIGNATURE_SHAPE",
            "an entry for algorithm 7f01 appended",
            blockLength(block, blockLength + extra.length),
            change(wire.length, 0, extra)));
    cases.add(reject("expired", NOT_AFTER, "EXPIRED", "now = not_after"));
    cases.add(
        reject(
            "not-after-too-far",
            NOT_AFTER - latest - 1,
            "NOT_AFTER_TOO_FAR",
            "not_after one second beyond lifetime + tolerance"));

    Fingerprint fingerprint = new Fingerprint(hex(base, "fingerprint"));
    int target = limits().powLeadingZeroBits();
    byte[] badNonce = nonceWith(fingerprint.bytes(), nonce.length, bits -> bits == target - 1);
    // bundle = 0a <len> identity_tlv 12 08 pow_nonce 18 <seq> ...
    Field tlv = Field.at(bundle, 0);
    Field powNonce = Field.at(bundle, tlv.end());
    Field seq = Field.at(bundle, powNonce.end());
    int offset = signedBundle.start();
    cases.add(
        reject(
            "proof-of-work-missed",
            NOW,
            "PROOF_OF_WORK",
            "another pow_nonce with 7 leading zero bits, one short of the target",
            change(offset + powNonce.start(), badNonce.length, badNonce)));
    cases.add(
        reject(
            "seq-zero",
            NOW,
            "SEQ",
            "the seq field removed, which makes it 0",
            change(1, signedBundle.start() - 1, varint(bundle.length - (seq.end() - seq.at()))),
            change(offset + seq.at(), seq.end() - seq.at(), new byte[0])));
    contentCases(cases, signedBundle, bundle, fingerprint.bytes());
    signatureBlockCases(cases, wire, block, entries);
    int padding = limits().maxSignedBundleBytes() + 1 - wire.length - 4;
    cases.add(
        reject(
            "too-large",
            NOW,
            "TOO_LARGE",
            "one byte over the size limit, through an unknown field 15 behind anchor_sigs",
            change(
                wire.length, 0, concat(HEX.parseHex("7a"), varint(padding), new byte[padding]))));
    cases.add(
        reject(
            "outer-varint-tenth-byte-continued",
            NOW,
            "MALFORMED",
            "the unknown field 15 behind anchor_sigs with a varint whose tenth byte has the"
                + " continuation bit and nothing behind it",
            change(wire.length, 0, HEX.parseHex("78" + "80".repeat(9) + "81"))));
    return cases;
  }

  /** Rules on the content of bundle 0: each fails before a signature is looked at. */
  private static void contentCases(
      JsonArray cases, Field outer, byte[] bundle, byte[] fingerprint) {
    // bundle = identity_tlv pow_nonce seq not_after sig_keys sig_keys kem_keys suites
    Field nonce = Field.at(bundle, Field.at(bundle, 0).end());
    Field seq = Field.at(bundle, nonce.end());
    Field notAfter = Field.at(bundle, seq.end());
    Field ed25519 = Field.at(bundle, notAfter.end());
    Field mlDsa = Field.at(bundle, ed25519.end());
    Field x25519 = Field.at(bundle, mlDsa.end());
    Field suites = Field.at(bundle, x25519.end());
    assertThat(suites.end()).isEqualTo(bundle.length);
    byte[] edKey = typedKey(bundle, ed25519);
    byte[] kemKey = typedKey(bundle, x25519);

    BundleCases in = new BundleCases(cases, outer, bundle);
    in.add("seq-2-to-63", "SEQ", "seq = 2^63", replace(seq, field(0x18, Long.MIN_VALUE)));
    in.add("seq-max-uint64", "SEQ", "seq = 2^64 - 1", replace(seq, field(0x18, -1)));
    in.add("not-after-zero", "NOT_AFTER", "not_after = 0", replace(notAfter, field(0x20, 0)));
    in.add(
        "not-after-2-to-63",
        "NOT_AFTER",
        "not_after = 2^63",
        replace(notAfter, field(0x20, Long.MIN_VALUE)));
    in.add(
        "not-after-max-int64",
        "NOT_AFTER_TOO_FAR",
        "not_after = 2^63 - 1",
        replace(notAfter, field(0x20, Long.MAX_VALUE)));
    in.add(
        "pow-nonce-short",
        "POW_NONCE",
        "a pow_nonce of 7 bytes that meets the target",
        replace(
            nonce,
            concat(
                HEX.parseHex("1207"),
                nonceWith(
                    fingerprint,
                    limits().powNonceLength() - 1,
                    bits -> bits >= limits().powLeadingZeroBits()))));
    in.add(
        "sig-keys-unsorted",
        "SIG_KEY_ORDER",
        "the Ed25519 entry behind the ML-DSA-87 entry",
        change(ed25519.at(), ed25519.end() - ed25519.at(), new byte[0]),
        change(mlDsa.end(), 0, Arrays.copyOfRange(bundle, ed25519.at(), ed25519.end())));
    in.add(
        "sig-keys-duplicate",
        "SIG_KEY_ORDER",
        "the Ed25519 entry twice",
        change(ed25519.end(), 0, Arrays.copyOfRange(bundle, ed25519.at(), ed25519.end())));
    in.add(
        "sig-key-short",
        "SIG_KEY",
        "an Ed25519 key of 31 bytes",
        replace(ed25519, sigKeyField(ED25519, Arrays.copyOf(edKey, 31))));
    INVALID_ED25519_KEYS.forEach(
        (kind, key) ->
            in.add(
                "sig-key-" + kind,
                "SIG_KEY",
                "the Ed25519 key replaced by " + describe(kind),
                replace(ed25519, sigKeyField(ED25519, HEX.parseHex(key)))));
    in.add(
        "sig-key-unknown-algorithm",
        "SIG_KEY_UNKNOWN_ALGORITHM",
        "a sig_keys entry of the unknown algorithm 7f01 appended",
        change(mlDsa.end(), 0, sigKeyField(UNKNOWN_ALG, new byte[1])));
    in.add(
        "sig-set-refused",
        "SIG_SET",
        "the ML-DSA-87 key removed: Ed25519 alone is not the set the policy accepts",
        change(mlDsa.at(), mlDsa.end() - mlDsa.at(), new byte[0]));
    in.add(
        "kem-keys-unsorted",
        "KEM_KEY_ORDER",
        "an entry of the unknown algorithm 0100 behind the X25519 entry",
        change(x25519.end(), 0, kemKeyField(0x0100, new byte[1])));
    in.add(
        "kem-keys-duplicate",
        "KEM_KEY_ORDER",
        "the X25519 entry twice",
        change(x25519.end(), 0, Arrays.copyOfRange(bundle, x25519.at(), x25519.end())));
    in.add(
        "kem-key-short",
        "KEM_KEY",
        "an X25519 key of 31 bytes",
        replace(x25519, kemKeyField(X25519, Arrays.copyOf(kemKey, 31))));
    in.add(
        "kem-keys-too-many",
        "KEM_KEY_COUNT",
        "8 entries of the unknown algorithms 7f01 to 7f08 appended: 9 kem_keys",
        change(
            x25519.end(),
            0,
            concat(
                IntStream.range(0, limits().maxKemKeys())
                    .mapToObj(i -> kemKeyField(UNKNOWN_ALG + i, new byte[1]))
                    .toArray(byte[][]::new))));
    in.add(
        "kem-key-id-above-u16",
        "MALFORMED",
        "a kem_keys entry with the alg_id 0x10000 appended",
        change(x25519.end(), 0, kemKeyField(0x10000, new byte[1])));
    in.add(
        "kem-key-empty-unknown-algorithm",
        "KEM_KEY",
        "a kem_keys entry of the unknown algorithm 7f01 without a key appended",
        change(x25519.end(), 0, kemKeyField(UNKNOWN_ALG, new byte[0])));
    in.add(
        "suites-too-many",
        "SUITE_COUNT",
        "the unknown suite ids 7f02 to 7f10 appended: 17 suites",
        change(
            suites.end(),
            0,
            concat(
                IntStream.range(0, limits().maxSuites() - 1)
                    .mapToObj(i -> field(0x38, UNKNOWN_SUITE + i))
                    .toArray(byte[][]::new))));
    in.add(
        "suite-above-u16",
        "MALFORMED",
        "the suite id 0x10000 appended, unpacked",
        change(suites.end(), 0, field(0x38, 0x10000)));
    in.add(
        "suite-duplicate",
        "SUITE_DUPLICATE",
        "the suite id 0201 again, as an unpacked element",
        change(suites.end(), 0, field(0x38, 0x0201)));
    in.add(
        "suite-duplicate-packed",
        "SUITE_DUPLICATE",
        "the suite id 0201 again, in a second packed field",
        change(suites.end(), 0, HEX.parseHex("3a028104")));
    in.add(
        "suite-duplicate-high-bits",
        "SUITE_DUPLICATE",
        "the suite id 2^32 + 0201 appended: the low 32 bits of the varint count",
        change(suites.end(), 0, field(0x38, (1L << 32) + 0x0201)));
    in.add(
        "field-length-negative",
        "MALFORMED",
        "field 8 with the length 2^32 - 1, which is negative as an int32",
        change(bundle.length, 0, HEX.parseHex("42ffffffff0f")));
  }

  private static void signatureBlockCases(
      JsonArray cases, byte[] wire, Field block, List<Field> entries) {
    Field first = entries.get(0);
    byte[] repeated = Arrays.copyOfRange(wire, first.at(), first.end());
    cases.add(
        reject(
            "signature-repeated-in-second-field",
            NOW,
            "MALFORMED",
            "a second anchor_sigs field with the Ed25519 entry: protobuf appends its entries",
            change(wire.length, 0, concat(HEX.parseHex("12"), varint(repeated.length), repeated))));
    Field id = Field.at(wire, first.start());
    Field signature = Field.at(wire, id.end());
    cases.add(
        reject(
            "signature-too-long",
            NOW,
            "ANCHOR_SIGNATURE_SHAPE",
            "the Ed25519 signature followed by one 00 byte",
            blockLength(block, block.end() - block.start() + 1),
            change(first.at() + 1, 1, varint(first.end() - first.start() + 1)),
            change(signature.at() + 1, 1, varint(signature.end() - signature.start() + 1)),
            change(signature.end(), 0, new byte[1])));
  }

  /** Encodings of the envelope that do not parse, appended behind anchor_sigs. */
  private static void envelopeRejects(JsonArray cases, int end) {
    Map<String, byte[]> appended = new LinkedHashMap<>();
    appended.put("outer-groups-101", nestedGroups(101));
    appended.put("outer-wire-type-6", HEX.parseHex("7e"));
    appended.put("outer-wire-type-7", HEX.parseHex("7f"));
    appended.put("outer-field-number-zero", HEX.parseHex("0200"));
    appended.put("outer-group-end-mismatch", HEX.parseHex("7b74"));
    appended.put("outer-varint-11-bytes", HEX.parseHex("78" + "80".repeat(10) + "00"));
    Map<String, String> descriptions =
        Map.of(
            "outer-groups-101", "101 nested groups of the unknown field 15",
            "outer-wire-type-6", "a tag of field 15 with wire type 6",
            "outer-wire-type-7", "a tag of field 15 with wire type 7",
            "outer-field-number-zero", "an empty field with the number 0",
            "outer-group-end-mismatch", "a group of field 15 closed by the group end of field 14",
            "outer-varint-11-bytes", "the unknown field 15 with a varint of 11 bytes");
    appended.forEach(
        (name, bytes) ->
            cases.add(
                reject(
                    name,
                    NOW,
                    "MALFORMED",
                    descriptions.get(name) + " behind anchor_sigs",
                    change(end, 0, bytes))));
  }

  /** {@code depth} groups of the unknown field 15, one inside the other. */
  static byte[] nestedGroups(int depth) {
    return HEX.parseHex("7b".repeat(depth) + "7c".repeat(depth));
  }

  /** The first nonce, counting up as a big-endian number, whose hash has such leading zeros. */
  private static byte[] nonceWith(byte[] fingerprint, int length, IntPredicate zeroBits) {
    for (long counter = 0; ; counter++) {
      byte[] number = ByteBuffer.allocate(Long.BYTES).putLong(counter).array();
      byte[] nonce = Arrays.copyOfRange(number, Long.BYTES - length, Long.BYTES);
      if (zeroBits.test(powZeroBits(fingerprint, nonce))) {
        return nonce;
      }
    }
  }

  /** Leading zero bits of the proof-of-work hash, counted up to 32. */
  private static int powZeroBits(byte[] fingerprint, byte[] nonce) {
    byte[] hash = sha256(sha256(concat(fingerprint, nonce)));
    return Integer.numberOfLeadingZeros(ByteBuffer.wrap(hash).getInt());
  }

  /** Reject cases that edit the {@code bundle} field of bundle 0. */
  private record BundleCases(JsonArray cases, Field outer, byte[] bundle) {

    /** {@code edits} have offsets within the bundle; its length in front of it is rewritten. */
    void add(String name, String reason, String description, JsonObject... edits) {
      int length = bundle.length;
      List<JsonObject> shifted = new ArrayList<>();
      for (JsonObject edit : edits) {
        int delete = edit.get("delete").getAsInt();
        byte[] insert = hex(edit, "insert");
        length += insert.length - delete;
        shifted.add(change(outer.start() + edit.get("offset").getAsInt(), delete, insert));
      }
      if (length != bundle.length) {
        shifted.add(0, change(1, outer.start() - 1, varint(length)));
      }
      cases.add(reject(name, NOW, reason, description, shifted.toArray(JsonObject[]::new)));
    }
  }

  private static JsonObject replace(Field field, byte[] bytes) {
    return change(field.at(), field.end() - field.at(), bytes);
  }

  /** A varint field with a one-byte tag. */
  private static byte[] field(int tag, long value) {
    return concat(new byte[] {(byte) tag}, varint(value));
  }

  /** The key bytes of a {@code sig_keys} or {@code kem_keys} field. */
  private static byte[] typedKey(byte[] bundle, Field entry) {
    Field key = Field.at(bundle, Field.at(bundle, entry.start()).end());
    return Arrays.copyOfRange(bundle, key.start(), key.end());
  }

  private static byte[] sigKeyField(int algId, byte[] key) {
    return KeyBundle.newBuilder().addSigKeys(typed(algId, key)).build().toByteArray();
  }

  private static byte[] kemKeyField(int algId, byte[] key) {
    return KeyBundle.newBuilder().addKemKeys(typed(algId, key)).build().toByteArray();
  }

  private static TypedKey typed(int algId, byte[] key) {
    return TypedKey.newBuilder().setAlgId(algId).setKey(ByteString.copyFrom(key)).build();
  }

  private static JsonObject accept(
      String name, int bundle, long now, String description, JsonObject... edits) {
    return bundleCase(name, bundle, now, "accept", "", description, edits);
  }

  private static JsonObject reject(
      String name, long now, String reason, String description, JsonObject... edits) {
    return bundleCase(name, 0, now, "reject", reason, description, edits);
  }

  private static JsonObject bundleCase(
      String name,
      int bundle,
      long now,
      String expect,
      String reason,
      String description,
      JsonObject[] edits) {
    JsonObject c = new JsonObject();
    c.addProperty("name", name);
    c.addProperty("bundle", bundle);
    c.add("edits", array(edits));
    c.addProperty("now", now);
    c.addProperty("expect", expect);
    c.addProperty("reason", reason);
    if (expect.equals("reject")) {
      // only a damaged signature can be told apart by verifying it and nothing earlier
      c.addProperty("beforeSignatures", !name.startsWith("damaged-signature-"));
    }
    c.addProperty("description", description);
    return c;
  }

  // ================================================================ protobuf and edits

  /** One protobuf field: tag at {@code at}, payload from {@code start} to {@code end}. */
  record Field(int at, int start, int end, int value) {

    static Field at(byte[] bytes, int at) {
      int[] position = {at};
      int tag = readVarint(bytes, position);
      int number = readVarint(bytes, position);
      if ((tag & 7) == 0) {
        return new Field(at, position[0], position[0], number);
      }
      return new Field(at, position[0], position[0] + number, number);
    }

    private static int readVarint(byte[] bytes, int[] position) {
      int result = 0;
      for (int shift = 0; ; shift += 7) {
        byte b = bytes[position[0]++];
        result |= (b & 0x7f) << shift;
        if (b >= 0) {
          return result;
        }
      }
    }
  }

  /** Rewrites the length of the {@code anchor_sigs} field, whose tag is one byte. */
  private static JsonObject blockLength(Field block, int length) {
    return change(block.at() + 1, block.start() - block.at() - 1, varint(length));
  }

  static byte[] varint(long value) {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    long rest = value;
    while ((rest & ~0x7f) != 0) {
      out.write((int) (rest & 0x7f) | 0x80);
      rest >>>= 7;
    }
    out.write((int) rest);
    return out.toByteArray();
  }

  static JsonObject change(int offset, int delete, byte[] insert) {
    JsonObject edit = new JsonObject();
    edit.addProperty("offset", offset);
    edit.addProperty("delete", delete);
    edit.addProperty("insert", HEX.formatHex(insert));
    return edit;
  }

  /** Applies edits whose offsets refer to {@code base}, ascending and not overlapping. */
  static byte[] edit(byte[] base, JsonArray edits) {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    int copied = 0;
    for (JsonElement element : edits) {
      JsonObject e = element.getAsJsonObject();
      int offset = e.get("offset").getAsInt();
      assertThat(offset).isBetween(copied, base.length);
      out.write(base, copied, offset - copied);
      out.writeBytes(hex(e, "insert"));
      copied = offset + e.get("delete").getAsInt();
    }
    out.write(base, copied, base.length - copied);
    return out.toByteArray();
  }

  // ================================================================ helpers

  static JsonObject header(String file) {
    JsonObject root = new JsonObject();
    root.addProperty("formatVersion", 1);
    root.addProperty("file", file);
    root.addProperty(
        "derivation", "SHAKE256(ASCII(\"rp-crypto-vectors-v1/<file>/<field>/<index>\"), <length>)");
    return root;
  }

  static JsonArray array(JsonObject[] objects) {
    JsonArray array = new JsonArray();
    for (JsonObject object : objects) {
      array.add(object);
    }
    return array;
  }

  private static BundleLimits limits() {
    return Protocol24Suites.registry().bundleLimits();
  }

  private static Signer signer(AlgId algId) {
    if (algId.equals(AlgId.of(ED25519))) {
      return new BcEd25519();
    }
    if (algId.equals(AlgId.of(ML_DSA_87))) {
      return new BcMlDsa87();
    }
    return new BcSlhDsaSha2256s();
  }

  private static String idHex(AlgId algId) {
    for (int id : new int[] {ED25519, ML_DSA_87, SLH_DSA, X25519}) {
      if (AlgId.of(id).equals(algId)) {
        return String.format("%04x", id);
      }
    }
    throw new AssertionError("no vectors for " + algId);
  }

  private static byte[] u16(int value) {
    return new byte[] {(byte) (value >> 8), (byte) value};
  }

  static byte[] concat(byte[]... parts) {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    for (byte[] part : parts) {
      out.writeBytes(part);
    }
    return out.toByteArray();
  }

  static byte[] sha256(byte[] input) {
    try {
      return MessageDigest.getInstance("SHA-256").digest(input);
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }
}
