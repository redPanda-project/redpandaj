package im.redpanda.crypto.suite;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import im.redpanda.crypto.AlgId;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * CI guard for the crypto registry (SPEC-crypto-agility §2.1, third acceptance criterion): the
 * checked-in {@code src/main/resources/crypto-registry.md} and {@code crypto-registry.json} must
 * match what {@link CryptoRegistry} renders from {@link StandardSuites}.
 *
 * <p>The light client vendors the JSON and tests its registry mirror against it; this test is what
 * makes redpandaj the source of truth for it.
 */
class CryptoRegistryTest {

  private static final String OUT_OF_DATE =
      "The checked-in crypto registry is out of date. Regenerate BOTH files with:\n  "
          + CryptoRegistry.REGENERATE_COMMAND
          + "\nand hand the new crypto-registry.json to the light client (vendored copy).\n";

  private final SuiteRegistry standard = TestSuites.standardRegistry();

  @Test
  void checkedInMarkdownMatchesTheRegistry() throws IOException {
    assertEquals(
        CryptoRegistry.renderMarkdown(standard),
        resource(CryptoRegistry.MARKDOWN_RESOURCE),
        OUT_OF_DATE);
  }

  @Test
  void checkedInJsonMatchesTheRegistry() throws IOException {
    assertEquals(
        CryptoRegistry.renderJson(standard), resource(CryptoRegistry.JSON_RESOURCE), OUT_OF_DATE);
  }

  /**
   * Self-check of the two drift tests above: a registry with one more row renders differently, so a
   * row added to {@link StandardSuites} without regenerating cannot go unnoticed.
   */
  @Test
  void anAdditionalRowChangesBothRenderings() throws IOException {
    SuiteRegistry withFakeRows = TestSuites.registry();

    String markdown = CryptoRegistry.renderMarkdown(withFakeRows);
    String json = CryptoRegistry.renderJson(withFakeRows);

    assertThat(markdown).isNotEqualTo(resource(CryptoRegistry.MARKDOWN_RESOURCE));
    assertThat(json).isNotEqualTo(resource(CryptoRegistry.JSON_RESOURCE));
    assertThat(markdown)
        .contains("| `0xFF01` | L-FAKE | LINK | DH `0xFF81` | `0xFF31` | `0xFF41` |");
    assertThat(markdown)
        .contains("| `0xFF31` | Fake AEAD (test-only) | AEAD | key 40, nonce 8, tag 20 |");
    assertThat(ids(JsonParser.parseString(json).getAsJsonObject().getAsJsonArray("suites")))
        .containsExactly("0x0101", "0xFF01", "0x0201", "0xFF01", "0x0301", "0xFF01");
  }

  @Test
  void theCheckedInFilesNeverContainATestOnlyId() throws IOException {
    for (String resource :
        List.of(CryptoRegistry.MARKDOWN_RESOURCE, CryptoRegistry.JSON_RESOURCE)) {
      assertThat(resource(resource).replace("0xFF00", "").replace("0xFFFF", ""))
          .as("only the two bounds of the test-only range may be named in %s", resource)
          .doesNotContain("0xFF");
    }
  }

  @Test
  void renderingIsDeterministicAndUsesUnixLineEnds() {
    assertThat(CryptoRegistry.renderMarkdown(standard))
        .isEqualTo(CryptoRegistry.renderMarkdown(standard))
        .doesNotContain("\r")
        .endsWith("|\n");
    assertThat(CryptoRegistry.renderJson(standard))
        .isEqualTo(CryptoRegistry.renderJson(standard))
        .doesNotContain("\r")
        .endsWith("}\n");
  }

  /** What the light client's mirror test relies on. Lengths are compared with the ports. */
  @Test
  void theJsonParsesAndHoldsTheRowsOfPhaseOne() {
    JsonObject root = JsonParser.parseString(CryptoRegistry.renderJson(standard)).getAsJsonObject();

    assertThat(root.keySet())
        .containsExactly(
            "formatVersion",
            "generatedFrom",
            "phase",
            "notes",
            "testOnlySuiteIds",
            "algorithms",
            "suites",
            "signatureSchemes");
    assertThat(root.get("formatVersion").getAsInt()).isEqualTo(1);
    assertThat(root.get("phase").getAsInt()).isEqualTo(1);
    assertThat(root.get("generatedFrom").getAsString()).isEqualTo(StandardSuites.class.getName());
    assertThat(root.getAsJsonArray("notes").toString())
        .contains("raw X25519", "0x0181", "rp-sig-v1");
    assertThat(root.getAsJsonObject("testOnlySuiteIds").get("first").getAsString())
        .isEqualTo("0xFF00");
    assertThat(root.getAsJsonObject("testOnlySuiteIds").get("last").getAsString())
        .isEqualTo("0xFFFF");

    JsonArray algorithms = root.getAsJsonArray("algorithms");
    assertThat(ids(algorithms)).containsExactly("0x0181", "0x0201", "0x0301", "0x0401");
    LinkSuite link = Protocol23Suites.link();
    JsonObject x25519 = algorithms.get(0).getAsJsonObject();
    assertThat(x25519.get("role").getAsString()).isEqualTo("DH");
    assertThat(x25519.get("name").getAsString()).contains("X25519").contains("raw");
    assertLengths(
        x25519,
        "publicKey",
        link.keyAgreement().publicKeyLength(),
        "privateKey",
        link.keyAgreement().privateKeyLength(),
        "seed",
        link.keyAgreement().seedLength(),
        "sharedSecret",
        link.keyAgreement().sharedSecretLength());
    JsonObject ed25519 = algorithms.get(1).getAsJsonObject();
    assertThat(ed25519.get("role").getAsString()).isEqualTo("SIG");
    assertLengths(
        ed25519,
        "publicKey",
        standard.signature().signer().publicKeyLength(),
        "privateKey",
        standard.signature().signer().privateKeyLength(),
        "seed",
        standard.signature().signer().seedLength(),
        "signature",
        standard.signature().signer().signatureLength());
    JsonObject aes = algorithms.get(2).getAsJsonObject();
    assertThat(aes.get("role").getAsString()).isEqualTo("AEAD");
    assertLengths(
        aes,
        "key",
        link.aead().keyLength(),
        "nonce",
        link.aead().nonceLength(),
        "tag",
        link.aead().tagLength());
    JsonObject hkdf = algorithms.get(3).getAsJsonObject();
    assertThat(hkdf.get("role").getAsString()).isEqualTo("KDF");
    assertLengths(hkdf, "hash", link.kdf().hashLength(), "maxExpand", link.kdf().maxExpandLength());

    JsonArray suites = root.getAsJsonArray("suites");
    assertThat(ids(suites)).containsExactly("0x0101", "0x0201", "0x0301");
    String[] names = {"L-C1", "O-C1", "E-C1"};
    String[] layers = {"LINK", "ONION", "E2E"};
    for (int i = 0; i < suites.size(); i++) {
      JsonObject suite = suites.get(i).getAsJsonObject();
      assertThat(suite.keySet())
          .containsExactly(
              "id", "name", "layer", "keyAgreement", "aead", "kdf", "sizes", "purpose");
      assertThat(suite.get("name").getAsString()).isEqualTo(names[i]);
      assertThat(suite.get("layer").getAsString()).isEqualTo(layers[i]);
      JsonObject keyAgreement = suite.getAsJsonObject("keyAgreement");
      assertThat(keyAgreement.get("role").getAsString()).isEqualTo("DH");
      assertThat(keyAgreement.getAsJsonArray("algorithms").toString()).isEqualTo("[\"0x0181\"]");
      assertThat(suite.get("aead").getAsString()).isEqualTo("0x0301");
      assertThat(suite.get("kdf").getAsString()).isEqualTo("0x0401");
      assertThat(suite.get("purpose").getAsString()).isNotBlank();
    }
    assertThat(suites.get(0).getAsJsonObject().getAsJsonObject("sizes").keySet()).isEmpty();
    assertThat(suites.get(1).getAsJsonObject().getAsJsonObject("sizes").get("cellSize").getAsInt())
        .isEqualTo(Protocol23Suites.onion().cellSize())
        .isEqualTo(2048);
    assertThat(suites.get(2).getAsJsonObject().getAsJsonObject("sizes").keySet()).isEmpty();

    JsonArray schemes = root.getAsJsonArray("signatureSchemes");
    assertThat(schemes).hasSize(1);
    JsonObject scheme = schemes.get(0).getAsJsonObject();
    assertThat(scheme.get("name").getAsString()).isEqualTo("S-C");
    assertThat(scheme.getAsJsonArray("algorithms").toString()).isEqualTo("[\"0x0201\"]");
    assertThat(scheme.get("signatureEncoding").getAsString()).isEqualTo("raw");
    assertThat(scheme.get("usedFor").getAsString()).isNotBlank();
  }

  /** Every id a suite or scheme refers to has a row in the algorithm table. */
  @Test
  void everyReferencedAlgorithmIsInTheAlgorithmTable() {
    JsonObject root =
        JsonParser.parseString(CryptoRegistry.renderJson(TestSuites.registry())).getAsJsonObject();
    List<String> known = ids(root.getAsJsonArray("algorithms"));

    for (JsonElement element : root.getAsJsonArray("suites")) {
      JsonObject suite = element.getAsJsonObject();
      suite
          .getAsJsonObject("keyAgreement")
          .getAsJsonArray("algorithms")
          .forEach(id -> assertThat(known).contains(id.getAsString()));
      assertThat(known).contains(suite.get("aead").getAsString(), suite.get("kdf").getAsString());
    }
    for (JsonElement element : root.getAsJsonArray("signatureSchemes")) {
      element
          .getAsJsonObject()
          .getAsJsonArray("algorithms")
          .forEach(id -> assertThat(known).contains(id.getAsString()));
    }
    assertThat(known).isSorted().doesNotHaveDuplicates();
  }

  /** The JSON is written by hand, so its string escaping is pinned here. */
  @Test
  void jsonStringsSurviveQuotesBackslashesControlAndNonAsciiCharacters() {
    String awkward = "quote \" backslash \\ tab \t newline \n umlaut ü dash – end";
    SuiteRegistry registry =
        SuiteRegistry.builder()
            .from(standard)
            .allowTestOnlySuites()
            .algorithm(FakeDiffieHellman.ALG_ID, awkward)
            .algorithm(FakeAead.ALG_ID, "Fake AEAD (test-only)")
            .algorithm(FakeKdf.ALG_ID, "Fake KDF (test-only)")
            .link(TestSuites.fakeLink())
            .build();

    String json = CryptoRegistry.renderJson(registry);

    assertThat(json).matches("[\\x20-\\x7E\\n]*");
    JsonArray algorithms =
        JsonParser.parseString(json).getAsJsonObject().getAsJsonArray("algorithms");
    List<String> names = new ArrayList<>();
    algorithms.forEach(row -> names.add(row.getAsJsonObject().get("name").getAsString()));
    assertThat(names).contains(awkward);
    assertThat(registry.algorithmName(AlgId.of(0xFF81))).contains(awkward);
  }

  private static void assertLengths(JsonObject algorithm, Object... namesAndValues) {
    JsonObject lengths = algorithm.getAsJsonObject("lengths");
    List<String> expectedNames = new ArrayList<>();
    for (int i = 0; i < namesAndValues.length; i += 2) {
      String name = (String) namesAndValues[i];
      expectedNames.add(name);
      assertThat(lengths.get(name).getAsInt()).as(name).isEqualTo(namesAndValues[i + 1]);
    }
    assertThat(lengths.keySet()).containsExactlyElementsOf(expectedNames);
  }

  private static List<String> ids(JsonArray rows) {
    List<String> ids = new ArrayList<>();
    rows.forEach(row -> ids.add(row.getAsJsonObject().get("id").getAsString()));
    return ids;
  }

  private static String resource(String name) throws IOException {
    try (InputStream in = CryptoRegistryTest.class.getResourceAsStream(name)) {
      assertNotNull(in, "missing classpath resource " + name);
      return new String(in.readAllBytes(), StandardCharsets.UTF_8);
    }
  }
}
