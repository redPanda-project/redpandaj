package im.redpanda.crypto.provider.bc;

import static im.redpanda.crypto.provider.bc.CrossLanguageVectorsTest.derive;
import static im.redpanda.crypto.provider.bc.CrossLanguageVectorsTest.hex;
import static im.redpanda.crypto.provider.bc.CrossLanguageVectorsTest.parse;
import static im.redpanda.crypto.provider.bc.CrossLanguageVectorsTest.render;
import static im.redpanda.crypto.provider.bc.CrossLanguageVectorsTest.resource;
import static im.redpanda.crypto.provider.bc.IdentityVectorsTest.array;
import static im.redpanda.crypto.provider.bc.IdentityVectorsTest.change;
import static im.redpanda.crypto.provider.bc.IdentityVectorsTest.concat;
import static im.redpanda.crypto.provider.bc.IdentityVectorsTest.edit;
import static im.redpanda.crypto.provider.bc.IdentityVectorsTest.header;
import static im.redpanda.crypto.provider.bc.IdentityVectorsTest.nestedGroups;
import static im.redpanda.crypto.provider.bc.IdentityVectorsTest.sha256;
import static im.redpanda.crypto.provider.bc.IdentityVectorsTest.varint;
import static org.assertj.core.api.Assertions.assertThat;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonNull;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.google.gson.JsonPrimitive;
import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.Layer;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.SignatureBlock;
import im.redpanda.crypto.SuiteId;
import im.redpanda.crypto.policy.MemoryPolicyStore;
import im.redpanda.crypto.policy.PolicyContent;
import im.redpanda.crypto.policy.PolicyDecision;
import im.redpanda.crypto.policy.PolicyDraft;
import im.redpanda.crypto.policy.PolicyEnvelope;
import im.redpanda.crypto.policy.PolicyResult;
import im.redpanda.crypto.policy.PolicyService;
import im.redpanda.crypto.policy.RootProfile;
import im.redpanda.crypto.policy.SuiteRule;
import im.redpanda.crypto.policy.SuiteSelector;
import im.redpanda.crypto.policy.SuiteState;
import im.redpanda.crypto.policy.TrustedRoot;
import im.redpanda.crypto.proto.CryptoPolicy;
import im.redpanda.crypto.proto.SigSet;
import im.redpanda.crypto.suite.CountingRootRegistry;
import im.redpanda.crypto.suite.PolicyLimits;
import im.redpanda.crypto.suite.Protocol24Suites;
import im.redpanda.crypto.suite.RootPurpose;
import im.redpanda.crypto.suite.RootSignatureSet;
import im.redpanda.crypto.suite.SignatureSet;
import im.redpanda.crypto.suite.SuiteRegistry;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * The policy vectors: {@code policy.json} and the test testnet root in the node's root file format.
 * {@link CrossLanguageVectorsTest} checks the committed files against {@link #generate()} for
 * drift; this class verifies them through the production {@link PolicyService}.
 *
 * <p><b>All keys here are test keys</b>: anybody can derive them from the file name.
 */
class PolicyVectorsTest {

  static final String POLICY_FILE = "policy.json";
  static final String ROOT_FILE = "policy-root-testnet.json";

  private static final HexFormat HEX = HexFormat.of();
  private static final byte[] NO_LABEL = new byte[0];

  private static final String WARNING =
      "TEST KEYS ONLY: the private keys are derived from public text; never trust these roots"
          + " outside tests and the lab";

  private static final int ED25519 = 0x0201;
  private static final int SLH_DSA = 0x0210;

  private static final int TESTNET = 0;
  private static final int PRODUCTION = 1;
  private static final int[] PROFILES = {0x8001, 1};

  private static final long ISSUED_AT = 1_800_000_000L;
  private static final long BIG_EPOCH = (1L << 53) + 1;

  // indexes into "policies"
  private static final int BASELINE = 0;
  private static final int SWITCH = 1;
  private static final int OTHER_SWITCH = 2;
  private static final int EVERYTHING = 3;
  private static final int UPDATE_REQUIRED = 4;
  private static final int PRODUCTION_POLICY = 5;

  /** The verifications a case starts, in order, one repeated over the same policy named once. */
  private enum Checks {
    NONE(),
    CHEAP(ED25519),
    BOTH(ED25519, SLH_DSA);

    private final int[] algIds;

    Checks(int... algIds) {
      this.algIds = algIds;
    }
  }

  private static SuiteRegistry suites() {
    return Protocol24Suites.registry();
  }

  // ================================================================ verification

  @Test
  void theFileStatesTheLimitsAndShippedSuitesOfThisBuild() {
    JsonObject root = parse(POLICY_FILE);
    assertThat(root.get("formatVersion").getAsInt()).isEqualTo(1);
    assertThat(root.get("limits")).isEqualTo(limitsJson());
    for (Layer layer : Layer.values()) {
      assertThat(suiteIds(root.getAsJsonObject("shippedSuites").getAsJsonArray(layer.name())))
          .isEqualTo(suites().shipped(layer));
    }
    int bytes = 0;
    for (String file : List.of(POLICY_FILE, ROOT_FILE)) {
      bytes += resource(file).getBytes(StandardCharsets.UTF_8).length;
    }
    assertThat(bytes).isLessThan(900 * 1024);
  }

  @Test
  void theFirstPolicyIsTheBaselineThisBuildShips() throws Exception {
    JsonObject draft;
    try (InputStream in =
        PolicyVectorsTest.class.getResourceAsStream("/crypto-policy-baseline.json")) {
      draft =
          JsonParser.parseString(new String(in.readAllBytes(), StandardCharsets.UTF_8))
              .getAsJsonObject();
    }
    List<PolicyDraft.Rule> rules = new ArrayList<>();
    for (JsonElement element : draft.getAsJsonArray("rules")) {
      JsonObject rule = element.getAsJsonObject();
      assertThat(rule.keySet()).containsExactlyInAnyOrder("suite", "state");
      rules.add(
          new PolicyDraft.Rule(
              rule.get("suite").getAsString(), rule.get("state").getAsString(), 0));
    }
    PolicyDraft baseline =
        new PolicyDraft(
            draft.get("epoch").getAsLong(),
            rules,
            strings(draft.getAsJsonArray("nodeSignatureSets")));
    JsonObject first =
        parse(POLICY_FILE).getAsJsonArray("policies").get(BASELINE).getAsJsonObject();
    assertThat(hex(first, "policy"))
        .isEqualTo(baseline.toContent(suites(), PROFILES[TESTNET], ISSUED_AT).bytes());
  }

  @Test
  void everyPolicyIsSignedByItsRootAndHasTheStatedEffect() throws Exception {
    JsonObject root = parse(POLICY_FILE);
    Map<Integer, RootProfile> roots = roots(root, suites());
    for (JsonElement element : root.getAsJsonArray("policies")) {
      JsonObject p = element.getAsJsonObject();
      String name = p.get("name").getAsString();
      byte[] policy = hex(p, "policy");
      byte[] wire = hex(p, "signedPolicy");
      byte[] prefix = hex(p, "signedBytesPrefix");
      assertThat(prefix).isEqualTo("rp-policy-v1".getBytes(StandardCharsets.US_ASCII));
      assertThat(sha256(concat(prefix, policy))).isEqualTo(hex(p, "signedBytesSha256"));
      PolicyEnvelope envelope = PolicyEnvelope.decode(suites(), wire);
      assertThat(envelope.policy()).isEqualTo(policy);
      PolicyContent content = PolicyContent.decode(suites(), policy);
      assertThat(content.epoch()).isEqualTo(p.get("epoch").getAsLong());
      RootProfile profile = roots.get(p.get("root").getAsInt());
      assertThat(content.rootProfile()).isEqualTo(profile.id());
      assertThat(profile.verify(RootPurpose.POLICY, policy, envelope.rootSigs())).as(name).isTrue();

      PolicyService service =
          new PolicyService(suites(), new TrustedRoot(profile, 1, wire), new MemoryPolicyStore());
      JsonObject effect = p.getAsJsonObject("effect");
      assertThat(service.testnetRoot()).isEqualTo(effect.get("testnet").getAsBoolean());
      for (Layer layer : Layer.values()) {
        for (SuiteId suite : suites().shipped(layer)) {
          assertThat(service.stateOf(suite).name())
              .as(name + " " + suite)
              .isEqualTo(effect.getAsJsonObject("states").get(suiteHex(suite)).getAsString());
        }
        assertThat(SuiteSelector.offer(service, layer))
            .as(name + " offer " + layer)
            .isEqualTo(suiteIds(effect.getAsJsonObject("offer").getAsJsonArray(layer.name())));
        assertThat(service.acceptanceOrder(layer))
            .as(name + " accept " + layer)
            .isEqualTo(suiteIds(effect.getAsJsonObject("accept").getAsJsonArray(layer.name())));
      }
      assertThat(service.unusableLayers().stream().map(Layer::name).toList())
          .as(name)
          .isEqualTo(strings(effect.getAsJsonArray("unusableLayers")));
      for (JsonElement s : effect.getAsJsonArray("sigSets")) {
        JsonObject set = s.getAsJsonObject();
        List<AlgId> ids =
            strings(set.getAsJsonArray("algIds")).stream()
                .map(id -> AlgId.of(Integer.parseInt(id, 16)))
                .toList();
        assertThat(service.acceptsSigSet(ids))
            .as(name + " " + ids)
            .isEqualTo(set.get("accepted").getAsBoolean());
      }
      for (JsonElement s : effect.getAsJsonArray("selections")) {
        JsonObject selection = s.getAsJsonObject();
        Layer layer = Layer.valueOf(selection.get("layer").getAsString());
        String selected =
            SuiteSelector.select(suiteIds(selection.getAsJsonArray("offered")), service, layer)
                .map(PolicyVectorsTest::suiteHex)
                .orElse(null);
        JsonElement expected = selection.get("selected");
        assertThat(selected)
            .as(name + " " + selection)
            .isEqualTo(expected.isJsonNull() ? null : expected.getAsString());
      }
    }
  }

  @Test
  void everyCaseHasItsOutcomeThroughThePolicyService() throws Exception {
    JsonObject root = parse(POLICY_FILE);
    CountingRootRegistry counting = new CountingRootRegistry(false);
    Map<Integer, RootProfile> roots = roots(root, counting.registry);
    JsonArray policies = root.getAsJsonArray("policies");

    int sizeCases = 0;
    List<String> names = new ArrayList<>();
    for (JsonElement element : root.getAsJsonArray("cases")) {
      JsonObject c = element.getAsJsonObject();
      String name = c.get("name").getAsString();
      names.add(name);
      RootProfile profile = roots.get(c.get("root").getAsInt());
      long floor = c.get("floor").getAsLong();
      JsonObject base = policies.get(c.get("policy").getAsInt()).getAsJsonObject();
      byte[] wire = edit(hex(base, "signedPolicy"), c.getAsJsonArray("edits"));

      int limit = suites().policyLimits().maxSignedPolicyBytes();
      if (name.equals("signed-policy-at-size-limit")) {
        assertThat(wire).hasSize(limit);
        sizeCases++;
      } else if (name.equals("signed-policy-too-large") || name.equals("size-before-parsing")) {
        assertThat(wire).hasSize(limit + 1);
        sizeCases++;
      }

      String expect;
      String reason;
      if (c.get("effective").isJsonNull()) {
        counting.verified.clear();
        try {
          PolicyService service =
              new PolicyService(
                  suites(), new TrustedRoot(profile, floor, wire), new MemoryPolicyStore());
          expect = "apply";
          reason = PolicyDecision.APPLIED.name();
          assertThat(service.signedPolicy()).as(name).isEqualTo(hex(base, "signedPolicy"));
        } catch (IllegalStateException e) {
          expect = "reject";
          reason = e.getMessage().substring(e.getMessage().lastIndexOf(' ') + 1);
        }
        PolicyResult judged =
            new PolicyResult(PolicyDecision.valueOf(reason), base.get("epoch").getAsLong());
        assertCountsAgainstSender(c, judged);
      } else {
        JsonObject held = policies.get(c.get("effective").getAsInt()).getAsJsonObject();
        byte[] effective = hex(held, "signedPolicy");
        PolicyService service =
            new PolicyService(
                suites(), new TrustedRoot(profile, floor, effective), new MemoryPolicyStore());
        counting.verified.clear();
        PolicyResult result = service.accept(wire);
        PolicyDecision decision = result.decision();
        assertCountsAgainstSender(c, result);
        reason = decision.name();
        expect =
            switch (decision) {
              case APPLIED -> "apply";
              case SAME -> "same";
              default -> "reject";
            };
        // the envelope is encoded anew: every accepted encoding ends up as the signed one
        assertThat(service.signedPolicy())
            .as(name)
            .isEqualTo(expect.equals("apply") ? hex(base, "signedPolicy") : effective);
      }

      assertThat(expect).as(name).isEqualTo(c.get("expect").getAsString());
      assertThat(reason).as(name).isEqualTo(c.get("reason").getAsString());
      // the order counts: the costly signature only after the cheap one
      assertThat(counting.verified.stream().distinct().toList())
          .as(name + " " + counting.verified)
          .isEqualTo(
              strings(c.getAsJsonArray("verified")).stream()
                  .map(id -> AlgId.of(Integer.parseInt(id, 16)))
                  .toList());
    }
    assertThat(sizeCases).isEqualTo(3);
    assertThat(names).doesNotHaveDuplicates();
  }

  private static void assertCountsAgainstSender(JsonObject c, PolicyResult result) {
    String name = c.get("name").getAsString();
    JsonObject counts = c.getAsJsonObject("countsAgainstSender");
    assertThat(result.countsAgainstSender(Long.MAX_VALUE))
        .as(name + " after a higher announcement")
        .isEqualTo(counts.get("higherAnnounced").getAsBoolean());
    assertThat(result.countsAgainstSender(result.epoch()))
        .as(name + " after an announcement of the delivered epoch")
        .isEqualTo(counts.get("deliveredAnnounced").getAsBoolean());
  }

  private static Map<Integer, RootProfile> roots(JsonObject file, SuiteRegistry registry)
      throws GeneralSecurityException {
    Map<Integer, RootProfile> result = new LinkedHashMap<>();
    JsonArray roots = file.getAsJsonArray("roots");
    for (int i = 0; i < roots.size(); i++) {
      JsonObject r = roots.get(i).getAsJsonObject();
      List<byte[]> publicKeys = new ArrayList<>();
      for (JsonElement m : r.getAsJsonArray("members")) {
        JsonObject member = m.getAsJsonObject();
        boolean ed = member.get("algId").getAsString().equals("0201");
        KeyPair pair =
            (ed ? new BcEd25519() : new BcSlhDsaSha2256s())
                .deriveKeyPair(hex(member, "seed"), NO_LABEL);
        assertThat(pair.publicKey().bytes()).isEqualTo(hex(member, "publicKey"));
        publicKeys.add(pair.publicKey().bytes());
      }
      result.put(i, RootProfile.of(registry, r.get("profileId").getAsInt(), publicKeys));
    }
    return result;
  }

  private static List<SuiteId> suiteIds(JsonArray ids) {
    return strings(ids).stream().map(id -> SuiteId.of(Integer.parseInt(id, 16))).toList();
  }

  private static List<String> strings(JsonArray values) {
    return values.asList().stream().map(JsonElement::getAsString).toList();
  }

  // ================================================================ generator: roots, policies

  static Map<String, String> generate() throws GeneralSecurityException {
    List<Map<AlgId, KeyPair>> keys = List.of(rootKeys(TESTNET), rootKeys(PRODUCTION));
    List<Signed> policies = policies(keys);

    JsonObject root = header(POLICY_FILE);
    root.addProperty("warning", WARNING);
    root.add("limits", limitsJson());
    JsonObject shipped = new JsonObject();
    for (Layer layer : Layer.values()) {
      shipped.add(layer.name(), suiteJson(suites().shipped(layer)));
    }
    root.add("shippedSuites", shipped);
    JsonArray roots = new JsonArray();
    for (int i = 0; i < keys.size(); i++) {
      roots.add(rootJson(i, keys.get(i)));
    }
    root.add("roots", roots);
    JsonArray list = new JsonArray();
    policies.forEach(p -> list.add(p.json()));
    root.add("policies", list);
    root.add("cases", cases(policies, keys));

    Map<String, String> files = new LinkedHashMap<>();
    files.put(POLICY_FILE, render(root));
    files.put(ROOT_FILE, render(rootFile(keys.get(TESTNET), policies.get(BASELINE))));
    return files;
  }

  private static JsonObject limitsJson() {
    PolicyLimits limits = suites().policyLimits();
    JsonObject json = new JsonObject();
    json.addProperty("maxSignedPolicyBytes", limits.maxSignedPolicyBytes());
    json.addProperty("maxRules", limits.maxRules());
    json.addProperty("maxSigSets", limits.maxSigSets());
    json.addProperty("maxSigSetAlgorithms", limits.maxSigSetAlgorithms());
    // the root signatures are one signature set
    json.addProperty("maxRootSigs", limits.maxSigSetAlgorithms());
    JsonObject signatureBytes = new JsonObject();
    signatureBytes.addProperty("0201", new BcEd25519().signatureLength());
    signatureBytes.addProperty("0210", new BcSlhDsaSha2256s().signatureLength());
    json.add("signatureBytes", signatureBytes);
    return json;
  }

  private static String seedField(int algId) {
    return algId == ED25519 ? "ed25519-seed" : "slh-dsa-seed";
  }

  private static byte[] rootSeed(int root, int algId) {
    return derive(POLICY_FILE, seedField(algId), root, algId == ED25519 ? 32 : 96);
  }

  static Map<AlgId, KeyPair> rootKeys(int root) {
    Map<AlgId, KeyPair> keys = new LinkedHashMap<>();
    keys.put(AlgId.of(ED25519), new BcEd25519().deriveKeyPair(rootSeed(root, ED25519), NO_LABEL));
    keys.put(
        AlgId.of(SLH_DSA), new BcSlhDsaSha2256s().deriveKeyPair(rootSeed(root, SLH_DSA), NO_LABEL));
    return keys;
  }

  private static JsonObject rootJson(int root, Map<AlgId, KeyPair> keys) {
    JsonObject json = new JsonObject();
    json.addProperty("name", root == TESTNET ? "TEST testnet root" : "TEST production root");
    json.addProperty("profileId", PROFILES[root]);
    json.addProperty("testnet", root == TESTNET);
    JsonArray members = new JsonArray();
    keys.forEach(
        (algId, pair) -> {
          int id = algId.equals(AlgId.of(ED25519)) ? ED25519 : SLH_DSA;
          JsonObject member = new JsonObject();
          member.addProperty("algId", String.format("%04x", id));
          member.addProperty("seed", HEX.formatHex(rootSeed(root, id)));
          member.addProperty("publicKey", HEX.formatHex(pair.publicKey().bytes()));
          members.add(member);
        });
    json.add("members", members);
    return json;
  }

  private static JsonObject rootFile(Map<AlgId, KeyPair> keys, Signed baseline) {
    JsonObject json = new JsonObject();
    json.addProperty("format", "redpanda-policy-root");
    json.addProperty("version", 1);
    json.addProperty("warning", WARNING);
    json.addProperty("rootProfile", PROFILES[TESTNET]);
    json.addProperty("minPolicyEpoch", 1);
    JsonArray publicKeys = new JsonArray();
    keys.values()
        .forEach(
            pair -> publicKeys.add(Base64.getEncoder().encodeToString(pair.publicKey().bytes())));
    json.add("publicKeys", publicKeys);
    json.addProperty("signedBaseline", Base64.getEncoder().encodeToString(baseline.wire()));
    return json;
  }

  private record Signed(byte[] policy, byte[] wire, JsonObject json) {}

  private static SuiteRule rule(int suite, SuiteState state) {
    return new SuiteRule(SuiteId.of(suite), state, 0);
  }

  private static List<SuiteRule> standardRules(SuiteState lh1, SuiteState lh2) {
    return List.of(
        rule(0x0111, lh1),
        rule(0x0112, lh2),
        rule(0x0201, SuiteState.PREFERRED),
        rule(0x0202, SuiteState.ACTIVE),
        rule(0x0301, SuiteState.PREFERRED));
  }

  private static List<AlgId> algs(int... ids) {
    return Arrays.stream(ids).mapToObj(AlgId::of).toList();
  }

  private static byte[] encode(
      int root, long epoch, List<SuiteRule> rules, List<List<AlgId>> sets) {
    return PolicyContent.encode(suites(), PROFILES[root], epoch, ISSUED_AT, rules, sets).bytes();
  }

  private static List<Signed> policies(List<Map<AlgId, KeyPair>> keys)
      throws GeneralSecurityException {
    List<List<AlgId>> sH = List.of(algs(0x0201, 0x0203));
    List<Signed> result = new ArrayList<>();
    result.add(
        sign(
            keys,
            result.size(),
            TESTNET,
            "baseline",
            "the baseline of spec section 2.3, epoch 1",
            encode(TESTNET, 1, standardRules(SuiteState.PREFERRED, SuiteState.ACTIVE), sH),
            effect(
                TESTNET,
                states("FORBIDDEN", "PREFERRED", "ACTIVE", "PREFERRED", "ACTIVE", "PREFERRED"),
                layers(ids(0x0111, 0x0112), ids(0x0201, 0x0202), ids(0x0301)),
                layers(ids(0x0111, 0x0112), ids(0x0201, 0x0202), ids(0x0301)),
                List.of(),
                List.of(
                    sigSet(true, 0x0201, 0x0203),
                    sigSet(false, 0x0201),
                    sigSet(false, 0x0203),
                    sigSet(false),
                    sigSet(false, 0x0201, 0x0203, 0x0210)),
                List.of(
                    selection("LINK", "0111", 0x0112, 0x0111),
                    selection("LINK", "0112", 0x0112),
                    selection("LINK", null, 0x0100),
                    selection("LINK", null, 0x7f02, 0x0201),
                    selection("LINK", null),
                    selection("ONION", "0202", 0x0202),
                    selection("E2E", "0301", 0x0301)))));
    result.add(
        sign(
            keys,
            result.size(),
            TESTNET,
            "switch",
            "epoch 2: the second LINK suite becomes PREFERRED",
            encode(TESTNET, 2, standardRules(SuiteState.ACTIVE, SuiteState.PREFERRED), sH),
            effect(
                TESTNET,
                states("FORBIDDEN", "ACTIVE", "PREFERRED", "PREFERRED", "ACTIVE", "PREFERRED"),
                layers(ids(0x0112, 0x0111), ids(0x0201, 0x0202), ids(0x0301)),
                layers(ids(0x0112, 0x0111), ids(0x0201, 0x0202), ids(0x0301)),
                List.of(),
                List.of(sigSet(true, 0x0201, 0x0203)),
                List.of(selection("LINK", "0112", 0x0111, 0x0112)))));
    result.add(
        sign(
            keys,
            result.size(),
            TESTNET,
            "other-switch",
            "another policy of epoch 2",
            encode(TESTNET, 2, standardRules(SuiteState.SUNSET, SuiteState.PREFERRED), sH),
            effect(
                TESTNET,
                states("FORBIDDEN", "SUNSET", "PREFERRED", "PREFERRED", "ACTIVE", "PREFERRED"),
                layers(ids(0x0112), ids(0x0201, 0x0202), ids(0x0301)),
                layers(ids(0x0112, 0x0111), ids(0x0201, 0x0202), ids(0x0301)),
                List.of(),
                List.of(sigSet(true, 0x0201, 0x0203)),
                List.of(
                    selection("LINK", "0111", 0x0111),
                    selection("LINK", "0112", 0x0111, 0x0112)))));
    result.add(
        sign(
            keys,
            result.size(),
            TESTNET,
            "everything",
            "epoch 3: every state, unknown suite ids, the unknown state 9, unknown algorithm ids,"
                + " eight signature sets, unknown and repeated fields in the signed bytes, 64"
                + " rules, one without a suite id, a set of 8 algorithms, no issued_at, 100"
                + " nested groups",
            everything(),
            effect(
                TESTNET,
                states("FORBIDDEN", "SUNSET", "PREFERRED", "FORBIDDEN", "ACTIVE", "EXPERIMENTAL"),
                layers(ids(0x0112), ids(0x0202), ids(0x0301)),
                layers(ids(0x0112, 0x0111), ids(0x0202), ids(0x0301)),
                List.of("E2E"),
                List.of(
                    sigSet(true, 0x0201, 0x0203),
                    sigSet(true, 0x0201, 0x0210),
                    sigSet(true, 0x0201, 0x0203, 0x0210),
                    sigSet(true, 0x7f10),
                    sigSet(true, 0x0201, 0x0203, 0x7f10),
                    sigSet(true, 0x0201, 0x0203, 0x0210, 0x7f01, 0x7f02, 0x7f03, 0x7f04, 0x7f05),
                    sigSet(false, 0x0201),
                    sigSet(false, 0x0203),
                    sigSet(false, 0x0201, 0x0203, 0x0204),
                    sigSet(false)),
                List.of(
                    selection("LINK", "0112", 0x0111, 0x0112),
                    selection("LINK", "0111", 0x0111),
                    selection("LINK", null, 0x0100, 0x7f02),
                    selection("ONION", null, 0x0201),
                    selection("ONION", "0202", 0x0201, 0x0202),
                    selection("E2E", "0301", 0x0301)))));
    result.add(
        sign(
            keys,
            result.size(),
            TESTNET,
            "update-required",
            "epoch 2^53 + 1: no LINK suite is PREFERRED or ACTIVE, O-C2 has no rule",
            encode(
                TESTNET,
                BIG_EPOCH,
                List.of(
                    rule(0x0111, SuiteState.SUNSET),
                    rule(0x0112, SuiteState.EXPERIMENTAL),
                    rule(0x0201, SuiteState.PREFERRED),
                    rule(0x0301, SuiteState.PREFERRED)),
                List.of(algs(0x0201, 0x0203), algs(0x0201, 0x0210))),
            effect(
                TESTNET,
                states(
                    "FORBIDDEN", "SUNSET", "EXPERIMENTAL", "PREFERRED", "FORBIDDEN", "PREFERRED"),
                layers(ids(0x0112), ids(0x0201), ids(0x0301)),
                layers(ids(0x0111, 0x0112), ids(0x0201), ids(0x0301)),
                List.of("LINK"),
                List.of(sigSet(true, 0x0201, 0x0210), sigSet(false, 0x0201)),
                List.of(
                    selection("LINK", "0111", 0x0112, 0x0111),
                    selection("LINK", "0112", 0x0112),
                    selection("ONION", null, 0x0202)))));
    result.add(
        sign(
            keys,
            result.size(),
            PRODUCTION,
            "production",
            "test profile 1, epoch 2, with an EXPERIMENTAL suite",
            encode(PRODUCTION, 2, standardRules(SuiteState.PREFERRED, SuiteState.EXPERIMENTAL), sH),
            effect(
                PRODUCTION,
                states(
                    "FORBIDDEN", "PREFERRED", "EXPERIMENTAL", "PREFERRED", "ACTIVE", "PREFERRED"),
                layers(ids(0x0111), ids(0x0201, 0x0202), ids(0x0301)),
                layers(ids(0x0111), ids(0x0201, 0x0202), ids(0x0301)),
                List.of(),
                List.of(sigSet(true, 0x0201, 0x0203)),
                List.of(
                    selection("LINK", null, 0x0112), selection("LINK", "0111", 0x0112, 0x0111)))));
    result.add(
        sign(
            keys,
            result.size(),
            TESTNET,
            "rule-order",
            "epoch 4: two suites of one state, in LINK the higher suite id first, in ONION the"
                + " lower one",
            encode(
                TESTNET,
                4,
                List.of(
                    rule(0x0112, SuiteState.ACTIVE),
                    rule(0x0111, SuiteState.ACTIVE),
                    rule(0x0201, SuiteState.PREFERRED),
                    rule(0x0202, SuiteState.PREFERRED),
                    rule(0x0301, SuiteState.PREFERRED)),
                sH),
            effect(
                TESTNET,
                states("FORBIDDEN", "ACTIVE", "ACTIVE", "PREFERRED", "PREFERRED", "PREFERRED"),
                layers(ids(0x0112, 0x0111), ids(0x0201, 0x0202), ids(0x0301)),
                layers(ids(0x0112, 0x0111), ids(0x0201, 0x0202), ids(0x0301)),
                List.of(),
                List.of(sigSet(true, 0x0201, 0x0203)),
                List.of(
                    selection("LINK", "0112", 0x0111, 0x0112),
                    selection("ONION", "0201", 0x0202, 0x0201)))));
    result.add(
        sign(
            keys,
            result.size(),
            TESTNET,
            "experimental-first",
            "epoch 5: in LINK and ONION the EXPERIMENTAL rule stands ahead of the other one",
            encode(
                TESTNET,
                5,
                List.of(
                    rule(0x0111, SuiteState.EXPERIMENTAL),
                    rule(0x0112, SuiteState.SUNSET),
                    rule(0x0202, SuiteState.EXPERIMENTAL),
                    rule(0x0201, SuiteState.ACTIVE),
                    rule(0x0301, SuiteState.PREFERRED)),
                sH),
            effect(
                TESTNET,
                states(
                    "FORBIDDEN", "EXPERIMENTAL", "SUNSET", "ACTIVE", "EXPERIMENTAL", "PREFERRED"),
                layers(ids(0x0111), ids(0x0201, 0x0202), ids(0x0301)),
                layers(ids(0x0112, 0x0111), ids(0x0201, 0x0202), ids(0x0301)),
                List.of("LINK"),
                List.of(sigSet(true, 0x0201, 0x0203)),
                List.of(
                    selection("LINK", "0112", 0x0111, 0x0112),
                    selection("ONION", "0201", 0x0202, 0x0201)))));
    result.add(
        sign(
            keys,
            result.size(),
            TESTNET,
            "sunset-first",
            "epoch 6: in LINK the SUNSET rule stands ahead of the ACTIVE one",
            encode(TESTNET, 6, standardRules(SuiteState.SUNSET, SuiteState.ACTIVE), sH),
            effect(
                TESTNET,
                states("FORBIDDEN", "SUNSET", "ACTIVE", "PREFERRED", "ACTIVE", "PREFERRED"),
                layers(ids(0x0112), ids(0x0201, 0x0202), ids(0x0301)),
                layers(ids(0x0112, 0x0111), ids(0x0201, 0x0202), ids(0x0301)),
                List.of(),
                List.of(sigSet(true, 0x0201, 0x0203)),
                List.of(
                    selection("LINK", "0112", 0x0111, 0x0112),
                    selection("LINK", "0111", 0x0111)))));
    result.add(
        sign(
            keys,
            result.size(),
            TESTNET,
            "encoding",
            "epoch 7: the states of the baseline, written with repeated root_profile bits above"
                + " 2^32, a repeated issued_at (the first one out of range) and suite_id, fields"
                + " of another wire type beside valid values and AlgIds above 2^32",
            encodingQuirks(),
            effect(
                TESTNET,
                states("FORBIDDEN", "PREFERRED", "ACTIVE", "PREFERRED", "ACTIVE", "PREFERRED"),
                layers(ids(0x0111, 0x0112), ids(0x0201, 0x0202), ids(0x0301)),
                layers(ids(0x0111, 0x0112), ids(0x0201, 0x0202), ids(0x0301)),
                List.of(),
                List.of(sigSet(true, 0x0201, 0x0203), sigSet(false, 0x0201)),
                List.of(selection("LINK", "0111", 0x0112, 0x0111)))));
    return result;
  }

  private static Signed sign(
      List<Map<AlgId, KeyPair>> keys,
      int index,
      int root,
      String name,
      String description,
      byte[] policy,
      JsonObject effect)
      throws GeneralSecurityException {
    byte[] optRand = derive(POLICY_FILE, "slh-dsa-opt-rand", index, 32);
    FixedDraws draws = new FixedDraws(optRand);
    BcEd25519 ed25519 = new BcEd25519();
    BcSlhDsaSha2256s slhDsa = new BcSlhDsaSha2256s(draws);
    RootSignatureSet set =
        new RootSignatureSet(
            PROFILES[root],
            "vectors",
            List.of(
                new SignatureSet.Member(ed25519, ed25519),
                new SignatureSet.Member(slhDsa, slhDsa)));
    Map<AlgId, PrivateKey> privateKeys = new LinkedHashMap<>();
    keys.get(root).forEach((algId, pair) -> privateKeys.put(algId, pair.privateKey()));
    SignatureBlock block = set.sign(privateKeys, RootPurpose.POLICY, policy);
    if (!draws.exhausted()) {
      throw new AssertionError("the hedged signature draws once");
    }
    byte[] wire = PolicyEnvelope.encode(suites(), policy, block);
    byte[] prefix = "rp-policy-v1".getBytes(StandardCharsets.US_ASCII);

    JsonObject json = new JsonObject();
    json.addProperty("name", name);
    json.addProperty("root", root);
    json.addProperty("epoch", PolicyContent.decode(suites(), policy).epoch());
    json.addProperty("description", description);
    json.addProperty("slhDsaOptRand", HEX.formatHex(optRand));
    json.addProperty("policy", HEX.formatHex(policy));
    json.addProperty("signedBytesPrefix", HEX.formatHex(prefix));
    json.addProperty("signedBytesSha256", HEX.formatHex(sha256(concat(prefix, policy))));
    json.addProperty("signedPolicy", HEX.formatHex(wire));
    json.add("effect", effect);
    return new Signed(policy, wire, json);
  }

  /** The policy of epoch 3, written by hand: a sender of this build produces none of this. */
  private static byte[] everything() {
    List<byte[]> parts = new ArrayList<>();
    // root_profile and epoch twice: the last one counts
    parts.add(HEX.parseHex("0801" + "08818002" + "1001" + "1003"));
    // no issued_at; the signed bytes start their own nesting count
    parts.add(nestedGroups(100));
    // a rule without suite_id is one for the id 0
    parts.add(ruleField(HEX.parseHex("1001")));
    // L-P23 PREFERRED
    parts.add(ruleField(HEX.parseHex("0880021002")));
    // L-H1: SUNSET, sunset_hint, then field 2 with wire type 2 and an unknown field 15
    parts.add(
        ruleField(
            concat(
                HEX.parseHex("089102" + "1003" + "18"),
                varint(1_900_000_000L),
                HEX.parseHex("1200" + "7a01aa"))));
    // L-H2: state 9, then PREFERRED
    parts.add(ruleField(HEX.parseHex("089202" + "1009" + "1002")));
    // O-C1: ACTIVE, then 9
    parts.add(ruleField(HEX.parseHex("088104" + "1001" + "1009")));
    // O-C2: suite id 2^32 + 0x0202 and state 2^32 + 1
    parts.add(
        ruleField(
            concat(
                HEX.parseHex("08"),
                varint((1L << 32) + 0x0202),
                HEX.parseHex("10"),
                varint((1L << 32) + 1))));
    // E-C1 without a state; sunset_hint 2^64 - 1
    parts.add(ruleField(concat(HEX.parseHex("088106" + "18"), varint(-1))));
    // unknown suites: PREFERRED, a test-only id ACTIVE, one with state 9
    parts.add(ruleField(concat(HEX.parseHex("08"), varint(0x7f02), HEX.parseHex("1002"))));
    parts.add(ruleField(concat(HEX.parseHex("08"), varint(0xff01), HEX.parseHex("1001"))));
    parts.add(ruleField(concat(HEX.parseHex("08"), varint(0x7f03), HEX.parseHex("1009"))));
    for (int i = 10; i < suites().policyLimits().maxRules(); i++) {
      parts.add(ruleField(concat(HEX.parseHex("08"), varint(0x7000 + i), HEX.parseHex("1001"))));
    }
    parts.add(sigSetField(0x0201, 0x0203));
    // unpacked elements and an unknown field inside a set
    parts.add(
        concat(
            HEX.parseHex("2a09"),
            HEX.parseHex("088104"),
            HEX.parseHex("089004"),
            HEX.parseHex("7a01aa")));
    parts.add(sigSetField(0x0201, 0x0203, 0x0210, 0x7f01, 0x7f02, 0x7f03, 0x7f04, 0x7f05));
    for (int id = 0x7f10; id <= 0x7f14; id++) {
      parts.add(sigSetField(id));
    }
    parts.add(HEX.parseHex("7a03aabbcc"));
    return concat(parts.toArray(byte[][]::new));
  }

  /** The policy of epoch 7, written by hand. */
  private static byte[] encodingQuirks() {
    byte[] set =
        concat(
            HEX.parseHex("08"),
            varint((1L << 32) + ED25519),
            HEX.parseHex("08"),
            varint((1L << 32) + 0x0203));
    return concat(
        // root_profile above 2^32, then field 1 as a fixed32
        HEX.parseHex("08"),
        varint((1L << 32) + PROFILES[TESTNET]),
        HEX.parseHex("0d01000000" + "1007"),
        // issued_at out of range, then in range, then field 3 as a fixed64
        HEX.parseHex("18"),
        varint(-1),
        HEX.parseHex("18"),
        varint(ISSUED_AT),
        HEX.parseHex("19ffffffffffffffff"),
        ruleField(HEX.parseHex("089102" + "1002")),
        // suite_id 0111, then 0112, then field 1 as a fixed32 that reads 0111
        ruleField(HEX.parseHex("089102" + "089202" + "0d11010000" + "1001")),
        ruleField(HEX.parseHex("088104" + "1002")),
        ruleField(HEX.parseHex("088204" + "1001")),
        ruleField(HEX.parseHex("088106" + "1002")),
        HEX.parseHex("2a"),
        varint(set.length),
        set);
  }

  private static byte[] ruleField(byte[] rule) {
    return concat(HEX.parseHex("22"), varint(rule.length), rule);
  }

  /** A {@code node_sig_sets} field with a packed list, as given. */
  private static byte[] sigSetField(int... ids) {
    SigSet.Builder set = SigSet.newBuilder();
    Arrays.stream(ids).forEach(set::addAlgIds);
    return CryptoPolicy.newBuilder().addNodeSigSets(set).build().toByteArray();
  }

  // ================================================================ generator: effects

  private static List<String> ids(int... values) {
    return Arrays.stream(values).mapToObj(v -> String.format("%04x", v)).toList();
  }

  private static String suiteHex(SuiteId suite) {
    for (int id : new int[] {0x0100, 0x0111, 0x0112, 0x0201, 0x0202, 0x0301}) {
      if (SuiteId.of(id).equals(suite)) {
        return String.format("%04x", id);
      }
    }
    throw new AssertionError("no vectors for " + suite);
  }

  private static JsonArray suiteJson(List<SuiteId> suiteIds) {
    return stringArray(suiteIds.stream().map(PolicyVectorsTest::suiteHex).toList());
  }

  private static JsonArray stringArray(List<String> values) {
    JsonArray array = new JsonArray();
    values.forEach(array::add);
    return array;
  }

  /** In the order 0100, 0111, 0112, 0201, 0202, 0301. */
  private static JsonObject states(String... states) {
    JsonObject json = new JsonObject();
    List<String> order = ids(0x0100, 0x0111, 0x0112, 0x0201, 0x0202, 0x0301);
    for (int i = 0; i < order.size(); i++) {
      json.addProperty(order.get(i), states[i]);
    }
    return json;
  }

  private static JsonObject layers(List<String> link, List<String> onion, List<String> e2e) {
    JsonObject json = new JsonObject();
    json.add("LINK", stringArray(link));
    json.add("ONION", stringArray(onion));
    json.add("E2E", stringArray(e2e));
    return json;
  }

  private static JsonObject sigSet(boolean accepted, int... algIds) {
    JsonObject json = new JsonObject();
    json.add("algIds", stringArray(ids(algIds)));
    json.addProperty("accepted", accepted);
    return json;
  }

  private static JsonObject selection(String layer, String selected, int... offered) {
    JsonObject json = new JsonObject();
    json.addProperty("layer", layer);
    json.add("offered", stringArray(ids(offered)));
    json.add("selected", selected == null ? JsonNull.INSTANCE : new JsonPrimitive(selected));
    return json;
  }

  private static JsonObject effect(
      int root,
      JsonObject states,
      JsonObject offer,
      JsonObject accept,
      List<String> unusable,
      List<JsonObject> sigSets,
      List<JsonObject> selections) {
    JsonObject json = new JsonObject();
    json.addProperty("testnet", root == TESTNET);
    json.add("states", states);
    json.add("offer", offer);
    json.add("accept", accept);
    json.add("unusableLayers", stringArray(unusable));
    json.add("sigSets", array(sigSets.toArray(JsonObject[]::new)));
    json.add("selections", array(selections.toArray(JsonObject[]::new)));
    return json;
  }

  // ================================================================ generator: cases

  /** One protobuf field: tag at {@code at}, payload from {@code start} to {@code end}. */
  private static IdentityVectorsTest.Field field(byte[] bytes, int at) {
    return IdentityVectorsTest.Field.at(bytes, at);
  }

  /** The positions of a {@code SignedPolicy} as this build encodes it. */
  private record Wire(
      byte[] bytes, IdentityVectorsTest.Field policy, List<IdentityVectorsTest.Field> entries) {

    static Wire of(byte[] bytes) {
      IdentityVectorsTest.Field policy = field(bytes, 0);
      List<IdentityVectorsTest.Field> entries = new ArrayList<>();
      for (int at = policy.end(); at < bytes.length; at = entries.get(entries.size() - 1).end()) {
        entries.add(field(bytes, at));
      }
      return new Wire(bytes, policy, entries);
    }

    /** The {@code sig} field of an entry. */
    IdentityVectorsTest.Field signature(int entry) {
      return field(bytes, field(bytes, entries.get(entry).start()).end());
    }

    byte[] entry(int index) {
      return Arrays.copyOfRange(bytes, entries.get(index).at(), entries.get(index).end());
    }

    JsonObject dropEntry(int index) {
      return change(entries.get(index).at(), entry(index).length, new byte[0]);
    }

    JsonObject append(byte[] more) {
      return change(bytes.length, 0, more);
    }

    /** The last byte of a signature XOR 1. */
    JsonObject damage(int entry) {
      int last = signature(entry).end() - 1;
      return change(last, 1, new byte[] {(byte) (bytes[last] ^ 1)});
    }

    /** Replaces {@code delete} bytes of an entry and rewrites the entry's length. */
    JsonObject[] inEntry(int index, int offset, int delete, byte[] insert) {
      IdentityVectorsTest.Field entry = entries.get(index);
      return new JsonObject[] {
        change(
            entry.at() + 1,
            entry.start() - entry.at() - 1,
            varint(entry.end() - entry.start() - delete + insert.length)),
        change(offset, delete, insert)
      };
    }

    /** {@code edits} have offsets within the policy; its length in front of it is rewritten. */
    JsonObject[] inPolicy(JsonObject... edits) {
      int length = policy.end() - policy.start();
      List<JsonObject> result = new ArrayList<>();
      for (JsonObject e : edits) {
        int delete = e.get("delete").getAsInt();
        byte[] insert = hex(e, "insert");
        length += insert.length - delete;
        result.add(change(policy.start() + e.get("offset").getAsInt(), delete, insert));
      }
      if (length != policy.end() - policy.start()) {
        result.add(0, change(1, policy.start() - 1, varint(length)));
      }
      return result.toArray(JsonObject[]::new);
    }
  }

  /** The first field of the policy with this tag byte. */
  private static IdentityVectorsTest.Field policyField(byte[] policy, int tag) {
    for (int at = 0; at < policy.length; ) {
      IdentityVectorsTest.Field next = field(policy, at);
      if (policy[at] == tag) {
        return next;
      }
      at = end(policy, at);
    }
    throw new AssertionError("no field " + tag);
  }

  /** The end of a field with a one-byte tag, wire type 0 or 2. */
  private static int end(byte[] policy, int at) {
    if ((policy[at] & 7) == 2) {
      return field(policy, at).end();
    }
    int position = at + 1;
    while (policy[position] < 0) {
      position++;
    }
    return position + 1;
  }

  private static JsonObject replaceVarint(byte[] policy, int tag, long value) {
    int at = 0;
    while (policy[at] != tag) {
      at = end(policy, at);
    }
    return change(at, end(policy, at) - at, concat(new byte[] {(byte) tag}, varint(value)));
  }

  private static JsonObject addToPolicy(byte[] policy, byte[] more) {
    return change(policy.length, 0, more);
  }

  private static final class Cases {
    private final JsonArray cases = new JsonArray();
    private final List<Signed> policies;

    private Cases(List<Signed> policies) {
      this.policies = policies;
    }

    int maxSize() {
      return suites().policyLimits().maxSignedPolicyBytes();
    }

    Wire wire(int policy) {
      return Wire.of(policies.get(policy).wire());
    }

    byte[] policy(int policy) {
      return policies.get(policy).policy();
    }

    /** Edits of the signed bytes of a policy; the signatures stay as they are. */
    JsonObject[] signedBytes(int policy, JsonObject... edits) {
      return wire(policy).inPolicy(edits);
    }

    void add(
        String name,
        int root,
        long floor,
        Integer effective,
        int policy,
        PolicyDecision reason,
        Checks checks,
        String description,
        JsonObject... edits) {
      JsonObject c = new JsonObject();
      c.addProperty("name", name);
      c.addProperty("root", root);
      c.addProperty("floor", floor);
      c.add("effective", effective == null ? JsonNull.INSTANCE : new JsonPrimitive(effective));
      c.addProperty("policy", policy);
      c.add("edits", array(edits));
      c.addProperty(
          "expect",
          reason == PolicyDecision.APPLIED
              ? "apply"
              : reason == PolicyDecision.SAME ? "same" : "reject");
      c.addProperty("reason", reason.name());
      c.add("verified", stringArray(ids(checks.algIds)));
      JsonObject counts = new JsonObject();
      counts.addProperty("higherAnnounced", countsAfterHigherAnnouncement(reason));
      counts.addProperty("deliveredAnnounced", countsAlways(reason));
      c.add("countsAgainstSender", counts);
      c.addProperty("description", description);
      cases.add(c);
    }

    private static boolean countsAlways(PolicyDecision reason) {
      return switch (reason) {
        case MALFORMED, SIGNATURE_SHAPE, BAD_SIGNATURE -> true;
        default -> false;
      };
    }

    /** An old policy is a fault only of a sender that announced a higher one. */
    private static boolean countsAfterHigherAnnouncement(PolicyDecision reason) {
      return countsAlways(reason)
          || reason == PolicyDecision.LOWER_EPOCH
          || reason == PolicyDecision.BELOW_FLOOR;
    }

    /** A testnet receiver, floor 1, that has the baseline and gets an edited next policy. */
    void apply(String name, String description, JsonObject... edits) {
      add(
          name,
          TESTNET,
          1,
          BASELINE,
          SWITCH,
          PolicyDecision.APPLIED,
          Checks.BOTH,
          description,
          edits);
    }

    /** The same receiver: rejected before any signature is verified. */
    void early(String name, PolicyDecision reason, String description, JsonObject... edits) {
      add(name, TESTNET, 1, BASELINE, SWITCH, reason, Checks.NONE, description, edits);
    }
  }

  private static JsonArray cases(List<Signed> policies, List<Map<AlgId, KeyPair>> keys)
      throws GeneralSecurityException {
    Cases c = new Cases(policies);
    acceptedCases(c);
    epochCases(c);
    signatureCases(c, keys);
    contentCases(c);
    envelopeCases(c);
    return c.cases;
  }

  private static void acceptedCases(Cases c) {
    Wire next = c.wire(SWITCH);
    int size = next.bytes().length;
    c.apply("next-epoch", "epoch 2 over epoch 1");
    c.add(
        "every-state-and-list-at-its-limit",
        TESTNET,
        1,
        BASELINE,
        EVERYTHING,
        PolicyDecision.APPLIED,
        Checks.BOTH,
        "64 rules, 8 signature sets, a set of 8 algorithms, unknown and repeated fields");
    c.add(
        "epoch-above-2-to-53",
        TESTNET,
        1,
        EVERYTHING,
        UPDATE_REQUIRED,
        PolicyDecision.APPLIED,
        Checks.BOTH,
        "epoch 2^53 + 1 over epoch 3");
    c.add(
        "first-policy",
        TESTNET,
        1,
        null,
        BASELINE,
        PolicyDecision.APPLIED,
        Checks.BOTH,
        "no policy in effect yet");
    c.add(
        "at-the-floor",
        TESTNET,
        2,
        null,
        SWITCH,
        PolicyDecision.APPLIED,
        Checks.BOTH,
        "epoch 2 with floor 2");
    c.add(
        "at-the-floor-above-2-to-53",
        TESTNET,
        BIG_EPOCH,
        null,
        UPDATE_REQUIRED,
        PolicyDecision.APPLIED,
        Checks.BOTH,
        "epoch and floor 2^53 + 1");
    c.add(
        "production-profile",
        PRODUCTION,
        1,
        null,
        PRODUCTION_POLICY,
        PolicyDecision.APPLIED,
        Checks.BOTH,
        "a policy of profile 1 at a receiver of profile 1");

    c.apply(
        "envelope-unknown-field",
        "an unknown field 15 behind root_sigs: the envelope is not signed",
        next.append(HEX.parseHex("7a03aabbcc")));
    c.apply(
        "envelope-policy-twice",
        "an empty policy field ahead of the real one: the last occurrence counts",
        change(0, 0, HEX.parseHex("0a00")));
    c.apply(
        "envelope-policy-wire-type",
        "08 00 (field 1 as a varint) at the end: an unknown field",
        next.append(HEX.parseHex("0800")));
    IdentityVectorsTest.Field first = next.entries().get(0);
    c.apply(
        "envelope-signature-wire-type",
        "0a 00 (field 1 with wire type 2) at the end of the first root_sigs entry: unknown, so"
            + " alg_id keeps its value",
        next.inEntry(0, first.end(), 0, HEX.parseHex("0a00")));
    c.apply(
        "envelope-signature-fields-twice",
        "an alg_id 7f01 and a signature of one byte ahead of those of the first root_sigs entry:"
            + " the last occurrence counts",
        next.inEntry(
            0,
            first.start(),
            0,
            concat(HEX.parseHex("08"), varint(0x7f01), HEX.parseHex("120100"))));
    IdentityVectorsTest.Field id = field(next.bytes(), first.start());
    c.apply(
        "envelope-id-high-bits",
        "2^32 added to alg_id of the first entry: the low 32 bits of the varint count",
        next.inEntry(
            0, first.start() + 1, id.end() - first.start() - 1, varint((1L << 32) + id.value())));
    long length = next.policy().end() - next.policy().start();
    c.apply(
        "envelope-length-high-bits",
        "2^32 added to the length of the policy field: the low 32 bits of the varint count",
        change(1, next.policy().start() - 1, varint((1L << 32) + length)));
    c.apply(
        "envelope-tag-high-bits",
        "2^32 added to the tag of the policy field",
        change(0, 1, varint((1L << 32) + next.bytes()[0])));
    byte[] padded = varint(length);
    padded[padded.length - 1] |= (byte) 0x80;
    c.apply(
        "envelope-long-varint",
        "the length of the policy field with a superfluous 00 byte",
        change(1, next.policy().start() - 1, concat(padded, new byte[1])));
    c.apply(
        "envelope-groups-100",
        "100 nested groups of the unknown field 15",
        next.append(nestedGroups(100)));
    // tag and two length bytes
    int padding = c.maxSize() - size - 3;
    c.apply(
        "signed-policy-at-size-limit",
        "a SignedPolicy of exactly 40960 bytes, through an unknown field 15",
        next.append(concat(HEX.parseHex("7a"), varint(padding), new byte[padding])));
  }

  private static void epochCases(Cases c) {
    Wire base = c.wire(BASELINE);
    c.add(
        "same",
        TESTNET,
        1,
        BASELINE,
        BASELINE,
        PolicyDecision.SAME,
        Checks.NONE,
        "the policy in effect again");
    c.add(
        "same-with-unsigned-field",
        TESTNET,
        1,
        BASELINE,
        BASELINE,
        PolicyDecision.SAME,
        Checks.NONE,
        "the same signed bytes, an unknown field in the envelope",
        base.append(HEX.parseHex("7a03aabbcc")));
    c.add(
        "same-with-damaged-signature",
        TESTNET,
        1,
        BASELINE,
        BASELINE,
        PolicyDecision.SAME,
        Checks.NONE,
        "the same signed bytes: the signatures are not looked at",
        base.damage(1));
    c.add(
        "same-without-signatures",
        TESTNET,
        1,
        BASELINE,
        BASELINE,
        PolicyDecision.SAME,
        Checks.NONE,
        "the same signed bytes without any root_sigs",
        change(base.policy().end(), base.bytes().length - base.policy().end(), new byte[0]));
    c.add(
        "same-at-the-floor",
        TESTNET,
        2,
        SWITCH,
        SWITCH,
        PolicyDecision.SAME,
        Checks.NONE,
        "epoch 2 in effect, floor 2");

    c.add(
        "same-with-duplicate-signature",
        TESTNET,
        1,
        BASELINE,
        BASELINE,
        PolicyDecision.MALFORMED,
        Checks.NONE,
        "the same signed bytes, the Ed25519 entry twice: the envelope is judged first",
        change(base.entries().get(0).end(), 0, base.entry(0)));

    c.add(
        "equivocation",
        TESTNET,
        1,
        SWITCH,
        OTHER_SWITCH,
        PolicyDecision.EQUIVOCATION,
        Checks.BOTH,
        "another signed policy of the effective epoch: the effective one stays");
    c.add(
        "equivocation-other-order",
        TESTNET,
        1,
        OTHER_SWITCH,
        SWITCH,
        PolicyDecision.EQUIVOCATION,
        Checks.BOTH,
        "the other one of the two is in effect");
    c.add(
        "same-epoch-damaged-signature-0201",
        TESTNET,
        1,
        SWITCH,
        OTHER_SWITCH,
        PolicyDecision.BAD_SIGNATURE,
        Checks.CHEAP,
        "another policy of the effective epoch, the Ed25519 signature damaged",
        c.wire(OTHER_SWITCH).damage(0));
    c.add(
        "same-epoch-damaged-signature-0210",
        TESTNET,
        1,
        SWITCH,
        OTHER_SWITCH,
        PolicyDecision.BAD_SIGNATURE,
        Checks.BOTH,
        "another policy of the effective epoch, the SLH-DSA signature damaged",
        c.wire(OTHER_SWITCH).damage(1));
    c.add(
        "same-epoch-missing-signature",
        TESTNET,
        1,
        SWITCH,
        OTHER_SWITCH,
        PolicyDecision.SIGNATURE_SHAPE,
        Checks.NONE,
        "another policy of the effective epoch without its SLH-DSA entry",
        c.wire(OTHER_SWITCH).dropEntry(1));

    c.add(
        "lower-epoch",
        TESTNET,
        1,
        SWITCH,
        BASELINE,
        PolicyDecision.LOWER_EPOCH,
        Checks.NONE,
        "epoch 1 while epoch 2 is in effect");
    byte[] big = c.policy(UPDATE_REQUIRED);
    c.add(
        "lower-epoch-above-2-to-53",
        TESTNET,
        1,
        UPDATE_REQUIRED,
        UPDATE_REQUIRED,
        PolicyDecision.LOWER_EPOCH,
        Checks.NONE,
        "epoch 2^53 while 2^53 + 1 is in effect: the two are equal as doubles",
        c.signedBytes(UPDATE_REQUIRED, replaceVarint(big, 0x10, BIG_EPOCH - 1)));
    c.add(
        "higher-epoch-above-2-to-53",
        TESTNET,
        1,
        UPDATE_REQUIRED,
        UPDATE_REQUIRED,
        PolicyDecision.BAD_SIGNATURE,
        Checks.CHEAP,
        "epoch 2^53 + 2 over 2^53 + 1, under the old signatures",
        c.signedBytes(UPDATE_REQUIRED, replaceVarint(big, 0x10, BIG_EPOCH + 1)));
    c.add(
        "below-floor",
        TESTNET,
        2,
        SWITCH,
        BASELINE,
        PolicyDecision.BELOW_FLOOR,
        Checks.NONE,
        "epoch 1 with floor 2 (the floor is checked before the effective epoch)");
    c.add(
        "one-below-floor",
        TESTNET,
        3,
        null,
        SWITCH,
        PolicyDecision.BELOW_FLOOR,
        Checks.NONE,
        "epoch 2 with floor 3 and no policy in effect");
    c.add(
        "one-below-floor-above-2-to-53",
        TESTNET,
        BIG_EPOCH + 1,
        null,
        UPDATE_REQUIRED,
        PolicyDecision.BELOW_FLOOR,
        Checks.NONE,
        "epoch 2^53 + 1 with floor 2^53 + 2");

    c.add(
        "other-root",
        TESTNET,
        1,
        BASELINE,
        PRODUCTION_POLICY,
        PolicyDecision.WRONG_ROOT,
        Checks.NONE,
        "a policy of profile 1 at a testnet receiver");
    c.add(
        "testnet-policy-at-production",
        PRODUCTION,
        1,
        null,
        SWITCH,
        PolicyDecision.WRONG_ROOT,
        Checks.NONE,
        "a testnet policy at a receiver of profile 1");
    c.add(
        "other-root-lower-epoch",
        PRODUCTION,
        1,
        PRODUCTION_POLICY,
        BASELINE,
        PolicyDecision.WRONG_ROOT,
        Checks.NONE,
        "the root is judged before the epoch comparison");
    c.add(
        "floor-before-root",
        TESTNET,
        3,
        null,
        PRODUCTION_POLICY,
        PolicyDecision.BELOW_FLOOR,
        Checks.NONE,
        "another root and below the floor");

    byte[] policy = c.policy(SWITCH);
    c.early(
        "root-profile-zero",
        PolicyDecision.WRONG_ROOT,
        "root_profile = 0",
        c.signedBytes(SWITCH, replaceVarint(policy, 0x08, 0)));
    c.early(
        "root-profile-above-u16",
        PolicyDecision.WRONG_ROOT,
        "root_profile = 0x18001, whose low 16 bits are the testnet profile",
        c.signedBytes(SWITCH, replaceVarint(policy, 0x08, 0x18001)));
    c.early(
        "epoch-zero",
        PolicyDecision.MALFORMED,
        "epoch = 0",
        c.signedBytes(SWITCH, replaceVarint(policy, 0x10, 0)));
    c.add(
        "epoch-zero-below-floor",
        TESTNET,
        2,
        SWITCH,
        SWITCH,
        PolicyDecision.MALFORMED,
        Checks.NONE,
        "epoch = 0 with floor 2: the range is judged before the floor",
        c.signedBytes(SWITCH, replaceVarint(policy, 0x10, 0)));
    c.early(
        "epoch-2-to-63",
        PolicyDecision.MALFORMED,
        "epoch = 2^63",
        c.signedBytes(SWITCH, replaceVarint(policy, 0x10, Long.MIN_VALUE)));
    c.early(
        "epoch-max-uint64",
        PolicyDecision.MALFORMED,
        "epoch = 2^64 - 1",
        c.signedBytes(SWITCH, replaceVarint(policy, 0x10, -1)));
    c.add(
        "epoch-max-int64",
        TESTNET,
        1,
        BASELINE,
        SWITCH,
        PolicyDecision.BAD_SIGNATURE,
        Checks.CHEAP,
        "epoch = 2^63 - 1 is in range; the signatures are those of epoch 2",
        c.signedBytes(SWITCH, replaceVarint(policy, 0x10, Long.MAX_VALUE)));
    c.early(
        "epoch-wire-type",
        PolicyDecision.MALFORMED,
        "epoch as field 2 with wire type 2: unknown, so the epoch is 0",
        c.signedBytes(
            SWITCH,
            change(
                policyField(policy, 0x10).at(),
                end(policy, policyField(policy, 0x10).at()) - policyField(policy, 0x10).at(),
                HEX.parseHex("1200"))));
  }

  private static void signatureCases(Cases c, List<Map<AlgId, KeyPair>> keys)
      throws GeneralSecurityException {
    Wire next = c.wire(SWITCH);
    IdentityVectorsTest.Field ed = next.signature(0);
    IdentityVectorsTest.Field slh = next.signature(1);
    for (int i = 0; i < 2; i++) {
      c.add(
          "damaged-signature-" + (i == 0 ? "0201" : "0210"),
          TESTNET,
          1,
          BASELINE,
          SWITCH,
          PolicyDecision.BAD_SIGNATURE,
          i == 0 ? Checks.CHEAP : Checks.BOTH,
          "the last byte of one signature XOR 01",
          next.damage(i));
    }
    c.early(
        "missing-signature-0201",
        PolicyDecision.SIGNATURE_SHAPE,
        "the Ed25519 entry removed",
        next.dropEntry(0));
    c.early(
        "missing-signature-0210",
        PolicyDecision.SIGNATURE_SHAPE,
        "the SLH-DSA entry removed",
        next.dropEntry(1));
    c.early(
        "no-signatures",
        PolicyDecision.SIGNATURE_SHAPE,
        "no root_sigs",
        change(next.policy().end(), next.bytes().length - next.policy().end(), new byte[0]));
    c.early(
        "extra-signature",
        PolicyDecision.SIGNATURE_SHAPE,
        "an entry for algorithm 7f01 appended",
        next.append(smallEntry(0x7f01)));
    c.early(
        "replaced-signature-0201",
        PolicyDecision.SIGNATURE_SHAPE,
        "two entries, but the Ed25519 signature stands under the id 7f01 behind the SLH-DSA entry",
        next.dropEntry(0),
        next.append(withAlgId(next, 0, 0x7f01)));
    IdentityVectorsTest.Field second = next.entries().get(1);
    c.early(
        "replaced-signature-0210",
        PolicyDecision.SIGNATURE_SHAPE,
        "two entries, but the SLH-DSA signature stands under the id 7f01",
        next.inEntry(
            1,
            second.start(),
            field(next.bytes(), second.start()).end() - second.start(),
            concat(HEX.parseHex("08"), varint(0x7f01))));
    c.early(
        "duplicate-signature",
        PolicyDecision.MALFORMED,
        "the Ed25519 entry twice",
        change(next.entries().get(0).end(), 0, next.entry(0)));
    c.early(
        "duplicate-replaces-signature",
        PolicyDecision.MALFORMED,
        "the Ed25519 entry twice and no SLH-DSA entry: two entries, both valid signatures",
        change(next.entries().get(1).at(), next.entry(1).length, next.entry(0)));
    c.early(
        "unsorted-signatures",
        PolicyDecision.MALFORMED,
        "the Ed25519 entry behind the SLH-DSA entry",
        next.dropEntry(0),
        next.append(next.entry(0)));
    c.early(
        "signature-too-long-0201",
        PolicyDecision.SIGNATURE_SHAPE,
        "the Ed25519 signature followed by one 00 byte",
        signatureLength(next, 0, ed, 1));
    c.early(
        "signature-too-short-0210",
        PolicyDecision.SIGNATURE_SHAPE,
        "the SLH-DSA signature without its last byte",
        signatureLength(next, 1, slh, -1));
    IdentityVectorsTest.Field entry = next.entries().get(0);
    IdentityVectorsTest.Field algId = field(next.bytes(), entry.start());
    c.early(
        "signature-id-above-u16",
        PolicyDecision.MALFORMED,
        "alg_id of the Ed25519 entry = 0x10201, whose low 16 bits are Ed25519",
        next.inEntry(0, entry.start() + 1, algId.end() - entry.start() - 1, varint(0x10201)));
    byte[] six = new byte[0];
    for (int i = 0; i < 6; i++) {
      six = concat(six, smallEntry(0x7f01 + i));
    }
    c.early(
        "signatures-at-limit",
        PolicyDecision.SIGNATURE_SHAPE,
        "8 entries: within the limit, not the shape of the profile",
        next.append(six));
    c.early(
        "signatures-too-many",
        PolicyDecision.TOO_LARGE,
        "9 entries",
        next.append(concat(six, smallEntry(0x7f07))));
    c.early(
        "signatures-too-many-unsorted",
        PolicyDecision.TOO_LARGE,
        "9 entries, the last one out of order: the number is judged before the ids",
        next.append(concat(six, smallEntry(0x0001))));

    BcEd25519 signer = new BcEd25519();
    PrivateKey testnet = keys.get(TESTNET).get(AlgId.of(ED25519)).privateKey();
    byte[] policy = c.policy(SWITCH);
    byte[] context = "policy".getBytes(StandardCharsets.US_ASCII);
    byte[] underSigPrefix =
        CrossLanguageVectorsTest.signedBytes(algs(ED25519, SLH_DSA), context, policy);
    Map<String, byte[]> foreign = new LinkedHashMap<>();
    Map<String, String> descriptions = new LinkedHashMap<>();
    foreign.put("ed25519-signature-rp-sig-v1", signer.sign(testnet, underSigPrefix));
    descriptions.put(
        "ed25519-signature-rp-sig-v1",
        "the Ed25519 signature of the root key over rp-sig-v1 with context \"policy\"");
    foreign.put("ed25519-signature-without-prefix", signer.sign(testnet, policy));
    descriptions.put(
        "ed25519-signature-without-prefix",
        "the Ed25519 signature of the root key over the policy bytes alone");
    foreign.put(
        "ed25519-signature-of-other-root",
        signer.sign(
            keys.get(PRODUCTION).get(AlgId.of(ED25519)).privateKey(),
            concat("rp-policy-v1".getBytes(StandardCharsets.US_ASCII), policy)));
    descriptions.put(
        "ed25519-signature-of-other-root",
        "the Ed25519 signature made with the key of the production test root");
    foreign.forEach(
        (name, signature) ->
            c.add(
                name,
                TESTNET,
                1,
                BASELINE,
                SWITCH,
                PolicyDecision.BAD_SIGNATURE,
                Checks.CHEAP,
                descriptions.get(name),
                change(ed.start(), ed.end() - ed.start(), signature)));
  }

  /** Makes the signature of an entry one byte longer or shorter and rewrites both lengths. */
  private static JsonObject[] signatureLength(
      Wire wire, int entry, IdentityVectorsTest.Field signature, int by) {
    IdentityVectorsTest.Field outer = wire.entries().get(entry);
    int length = signature.end() - signature.start() + by;
    byte[] lengthBytes = varint(length);
    int inner = outer.end() - outer.start() + by;
    inner += lengthBytes.length - (signature.start() - signature.at() - 1);
    return new JsonObject[] {
      change(outer.at() + 1, outer.start() - outer.at() - 1, varint(inner)),
      change(signature.at() + 1, signature.start() - signature.at() - 1, lengthBytes),
      by > 0
          ? change(signature.end(), 0, new byte[by])
          : change(signature.end() + by, -by, new byte[0])
    };
  }

  /** A {@code root_sigs} field: the signature of an entry under another id. */
  private static byte[] withAlgId(Wire wire, int entry, int algId) {
    IdentityVectorsTest.Field outer = wire.entries().get(entry);
    int sig = field(wire.bytes(), outer.start()).end();
    byte[] body =
        concat(
            HEX.parseHex("08"), varint(algId), Arrays.copyOfRange(wire.bytes(), sig, outer.end()));
    return concat(new byte[] {wire.bytes()[outer.at()]}, varint(body.length), body);
  }

  /** A {@code root_sigs} field with a signature of one byte. */
  private static byte[] smallEntry(int algId) {
    byte[] entry = concat(HEX.parseHex("08"), varint(algId), HEX.parseHex("120100"));
    return concat(HEX.parseHex("12"), varint(entry.length), entry);
  }

  private static void contentCases(Cases c) {
    byte[] policy = c.policy(SWITCH);
    int sets = policyField(policy, 0x2a).at();
    byte[] full = c.policy(EVERYTHING);
    c.early(
        "suite-twice",
        PolicyDecision.MALFORMED,
        "a second rule for 0111",
        c.signedBytes(SWITCH, addToPolicy(policy, ruleField(HEX.parseHex("0891021001")))));
    c.early(
        "suite-twice-high-bits",
        PolicyDecision.MALFORMED,
        "a second rule with the suite id 2^32 + 0111",
        c.signedBytes(
            SWITCH,
            addToPolicy(
                policy, ruleField(concat(HEX.parseHex("08"), varint((1L << 32) + 0x0111))))));
    c.early(
        "unknown-suite-twice",
        PolicyDecision.MALFORMED,
        "two rules for the unknown suite 7f02",
        c.signedBytes(
            SWITCH,
            addToPolicy(
                policy,
                concat(ruleField(HEX.parseHex("0882fe01")), ruleField(HEX.parseHex("0882fe01"))))));
    c.early(
        "suite-id-above-u16",
        PolicyDecision.MALFORMED,
        "a rule with the suite id 0x10000",
        c.signedBytes(SWITCH, addToPolicy(policy, ruleField(HEX.parseHex("08808004")))));
    c.early(
        "rule-not-a-message",
        PolicyDecision.MALFORMED,
        "a rule that ends inside a field",
        c.signedBytes(SWITCH, addToPolicy(policy, ruleField(HEX.parseHex("08")))));
    c.add(
        "rules-too-many",
        TESTNET,
        1,
        BASELINE,
        EVERYTHING,
        PolicyDecision.TOO_LARGE,
        Checks.NONE,
        "65 rules",
        c.signedBytes(
            EVERYTHING, addToPolicy(full, ruleField(concat(HEX.parseHex("08"), varint(0x6000))))));
    c.add(
        "rules-too-many-and-suite-twice",
        TESTNET,
        1,
        BASELINE,
        EVERYTHING,
        PolicyDecision.TOO_LARGE,
        Checks.NONE,
        "65 rules, the last one a second rule for 0111: the number is judged before the rules",
        c.signedBytes(EVERYTHING, addToPolicy(full, ruleField(HEX.parseHex("0891021001")))));
    c.add(
        "signature-sets-too-many",
        TESTNET,
        1,
        BASELINE,
        EVERYTHING,
        PolicyDecision.TOO_LARGE,
        Checks.NONE,
        "9 signature sets",
        c.signedBytes(EVERYTHING, addToPolicy(full, sigSetField(0x7f20))));
    c.early(
        "signature-set-too-large",
        PolicyDecision.TOO_LARGE,
        "a set of 9 algorithms",
        c.signedBytes(SWITCH, addToPolicy(policy, sigSetField(1, 2, 3, 4, 5, 6, 7, 8, 9))));
    c.early(
        "signature-set-too-large-and-unsorted",
        PolicyDecision.TOO_LARGE,
        "a set of 9 algorithms in descending order: the number is judged before the ids",
        c.signedBytes(SWITCH, addToPolicy(policy, sigSetField(9, 8, 7, 6, 5, 4, 3, 2, 1))));
    c.early(
        "signature-set-empty",
        PolicyDecision.MALFORMED,
        "a set without an algorithm",
        c.signedBytes(SWITCH, addToPolicy(policy, HEX.parseHex("2a00"))));
    c.early(
        "signature-set-unsorted",
        PolicyDecision.MALFORMED,
        "a set 0203, 0201",
        c.signedBytes(SWITCH, addToPolicy(policy, sigSetField(0x0203, 0x0201))));
    c.early(
        "signature-set-duplicate",
        PolicyDecision.MALFORMED,
        "a set 0201, 0201",
        c.signedBytes(SWITCH, addToPolicy(policy, sigSetField(0x0201, 0x0201))));
    c.early(
        "signature-set-id-above-u16",
        PolicyDecision.MALFORMED,
        "a set with the algorithm 0x10000",
        c.signedBytes(SWITCH, addToPolicy(policy, sigSetField(0x10000))));
    c.early(
        "no-signature-sets",
        PolicyDecision.MALFORMED,
        "node_sig_sets removed",
        c.signedBytes(SWITCH, change(sets, policy.length - sets, new byte[0])));
    c.early(
        "issued-at-2-to-63",
        PolicyDecision.MALFORMED,
        "issued_at = 2^63",
        c.signedBytes(SWITCH, replaceVarint(policy, 0x18, Long.MIN_VALUE)));
    c.early(
        "policy-not-protobuf",
        PolicyDecision.MALFORMED,
        "a tag with wire type 7 at the end of the signed bytes",
        c.signedBytes(SWITCH, addToPolicy(policy, HEX.parseHex("7f"))));
    c.add(
        "same-epoch-suite-twice",
        TESTNET,
        1,
        SWITCH,
        SWITCH,
        PolicyDecision.MALFORMED,
        Checks.NONE,
        "other signed bytes of the effective epoch with a suite twice: no signature is looked at",
        c.signedBytes(SWITCH, addToPolicy(policy, ruleField(HEX.parseHex("0891021001")))));
    c.add(
        "lower-epoch-before-content",
        TESTNET,
        1,
        SWITCH,
        BASELINE,
        PolicyDecision.LOWER_EPOCH,
        Checks.NONE,
        "a lower epoch with a suite twice: the epochs are compared before the content",
        c.signedBytes(
            BASELINE, addToPolicy(c.policy(BASELINE), ruleField(HEX.parseHex("0891021001")))));
    List<JsonObject> both =
        new ArrayList<>(
            List.of(
                c.signedBytes(SWITCH, addToPolicy(policy, ruleField(HEX.parseHex("0891021001"))))));
    both.add(c.wire(SWITCH).dropEntry(1));
    c.early(
        "content-before-signature-shape",
        PolicyDecision.MALFORMED,
        "a suite twice and a signature missing",
        both.toArray(JsonObject[]::new));
  }

  private static void envelopeCases(Cases c) {
    Wire next = c.wire(SWITCH);
    Map<String, byte[]> appended = new LinkedHashMap<>();
    Map<String, String> descriptions = new LinkedHashMap<>();
    appended.put("envelope-groups-101", nestedGroups(101));
    descriptions.put("envelope-groups-101", "101 nested groups of the unknown field 15");
    appended.put("envelope-wire-type-6", HEX.parseHex("7e"));
    descriptions.put("envelope-wire-type-6", "a tag of field 15 with wire type 6");
    appended.put("envelope-wire-type-7", HEX.parseHex("7f"));
    descriptions.put("envelope-wire-type-7", "a tag of field 15 with wire type 7");
    appended.put("envelope-field-number-zero", HEX.parseHex("0200"));
    descriptions.put("envelope-field-number-zero", "an empty field with the number 0");
    appended.put("envelope-group-end-mismatch", HEX.parseHex("7b74"));
    descriptions.put(
        "envelope-group-end-mismatch", "a group of field 15 closed by the group end of field 14");
    appended.put("envelope-varint-11-bytes", HEX.parseHex("78" + "80".repeat(10) + "00"));
    descriptions.put("envelope-varint-11-bytes", "a varint of 11 bytes");
    appended.forEach(
        (name, bytes) ->
            c.early(name, PolicyDecision.MALFORMED, descriptions.get(name), next.append(bytes)));
    c.early(
        "envelope-truncated",
        PolicyDecision.MALFORMED,
        "the last byte missing",
        change(next.bytes().length - 1, 1, new byte[0]));
    c.early(
        "envelope-without-policy",
        PolicyDecision.MALFORMED,
        "the policy field removed: an empty policy has the epoch 0",
        change(0, next.policy().end(), new byte[0]));
    int padding = c.maxSize() + 1 - next.bytes().length - 3;
    c.early(
        "signed-policy-too-large",
        PolicyDecision.TOO_LARGE,
        "one byte over the size limit, through an unknown field 15",
        next.append(concat(HEX.parseHex("7a"), varint(padding), new byte[padding])));
    // the size alone: what follows does not parse
    c.early(
        "size-before-parsing",
        PolicyDecision.TOO_LARGE,
        "40961 bytes that do not parse",
        next.append(filled(c.maxSize() + 1 - next.bytes().length, 0x7f)));
    c.early(
        "envelope-varint-tenth-byte-continued",
        PolicyDecision.MALFORMED,
        "the unknown field 15 with a varint whose tenth byte has the continuation bit and nothing"
            + " behind it",
        next.append(HEX.parseHex("78" + "80".repeat(9) + "81")));
  }

  private static byte[] filled(int length, int value) {
    byte[] bytes = new byte[length];
    Arrays.fill(bytes, (byte) value);
    return bytes;
  }
}
