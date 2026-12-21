package im.redpanda.crypto.suite;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.Layer;
import im.redpanda.crypto.SuiteId;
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

  @Test
  void theMarkdownEndsWithTheValuesSection() {
    assertThat(CryptoRegistry.renderMarkdown(standard))
        .contains("(format version 2)")
        .endsWith(
            "\n## Values\n\n- limits: none yet\n- lifetimes: none yet\n- signatureSets: S-C"
                + " [`0x0201`], S-H [`0x0201` `0x0203`]\n- anchorSets: anchor-node-v1 [`0x0201`"
                + " `0x0203` `0x0210`]\n- fixedPurpose: fingerprint `0x0501`, proofOfWork"
                + " `0x0501`, negativeCache `0x0501`, updateDigest `0x0502`, nodeSeedExpansion"
                + " `0x0501`\n");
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
        .containsExactly("0x0100", "0xFF01", "0x0201", "0xFF01", "0x0301", "0xFF01");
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
        .endsWith("`\n");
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
            "signatureSchemes",
            "values");
    assertThat(root.get("formatVersion").getAsInt()).isEqualTo(2);
    assertThat(root.getAsJsonObject("values").keySet())
        .containsExactly("limits", "lifetimes", "signatureSets", "anchorSets", "fixedPurpose");
    JsonObject values = root.getAsJsonObject("values");
    for (String section : List.of("limits", "lifetimes")) {
      assertThat(values.getAsJsonObject(section).keySet()).isEmpty();
    }
    JsonObject signatureSets = values.getAsJsonObject("signatureSets");
    assertThat(signatureSets.keySet()).containsExactly("S-C", "S-H");
    assertThat(signatureSets.get("S-C").toString()).isEqualTo("[\"0x0201\"]");
    assertThat(signatureSets.get("S-H").toString()).isEqualTo("[\"0x0201\",\"0x0203\"]");
    JsonObject anchorSets = values.getAsJsonObject("anchorSets");
    assertThat(anchorSets.keySet()).containsExactly("anchor-node-v1");
    assertThat(anchorSets.get("anchor-node-v1").toString())
        .isEqualTo("[\"0x0201\",\"0x0203\",\"0x0210\"]");
    JsonObject fixedPurpose = values.getAsJsonObject("fixedPurpose");
    assertThat(fixedPurpose.keySet())
        .containsExactly(
            "fingerprint", "proofOfWork", "negativeCache", "updateDigest", "nodeSeedExpansion");
    assertThat(fixedPurpose.get("fingerprint").getAsString()).isEqualTo("0x0501");
    assertThat(fixedPurpose.get("proofOfWork").getAsString()).isEqualTo("0x0501");
    assertThat(fixedPurpose.get("negativeCache").getAsString()).isEqualTo("0x0501");
    assertThat(fixedPurpose.get("updateDigest").getAsString()).isEqualTo("0x0502");
    assertThat(fixedPurpose.get("nodeSeedExpansion").getAsString()).isEqualTo("0x0501");
    assertThat(root.get("phase").getAsInt()).isEqualTo(1);
    assertThat(root.get("generatedFrom").getAsString()).isEqualTo(StandardSuites.class.getName());
    assertThat(root.getAsJsonArray("notes").toString())
        .contains("algorithm 0x0181 X25519 Diffie-Hellman (raw", "rp-sig-v1");
    assertThat(root.getAsJsonObject("testOnlySuiteIds").get("first").getAsString())
        .isEqualTo("0xFF00");
    assertThat(root.getAsJsonObject("testOnlySuiteIds").get("last").getAsString())
        .isEqualTo("0xFFFF");

    JsonArray algorithms = root.getAsJsonArray("algorithms");
    assertThat(ids(algorithms))
        .containsExactly(
            "0x0181", "0x0201", "0x0203", "0x0210", "0x0301", "0x0401", "0x0501", "0x0502");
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
    for (int i = 2; i <= 3; i++) {
      JsonObject postQuantum = algorithms.get(i).getAsJsonObject();
      assertThat(postQuantum.get("role").getAsString()).isEqualTo("SIG");
      assertThat(postQuantum.get("name").getAsString()).containsAnyOf("ML-DSA-87", "SLH-DSA");
    }
    JsonObject aes = algorithms.get(4).getAsJsonObject();
    assertThat(aes.get("role").getAsString()).isEqualTo("AEAD");
    assertLengths(
        aes,
        "key",
        link.aead().keyLength(),
        "nonce",
        link.aead().nonceLength(),
        "tag",
        link.aead().tagLength());
    JsonObject hkdf = algorithms.get(5).getAsJsonObject();
    assertThat(hkdf.get("role").getAsString()).isEqualTo("KDF");
    assertLengths(hkdf, "hash", link.kdf().hashLength(), "maxExpand", link.kdf().maxExpandLength());
    String[] fixedPurposes = {"fingerprint", "updateDigest"};
    for (int i = 0; i < fixedPurposes.length; i++) {
      JsonObject digest = algorithms.get(6 + i).getAsJsonObject();
      assertThat(digest.get("role").getAsString()).isEqualTo("HASH");
      assertLengths(
          digest, "hash", standard.fixedPurposeDigest(fixedPurposes[i]).orElseThrow().length());
    }

    JsonArray suites = root.getAsJsonArray("suites");
    assertThat(ids(suites)).containsExactly("0x0100", "0x0201", "0x0301");
    String[] names = {"L-P23", "O-C1", "E-C1"};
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
    assertThat(scheme.get("usedFor").getAsString())
        .startsWith("Usage under protocol 23: node identity records")
        .contains("With protocol 24 node identities move to S-H");
  }

  /**
   * What the notes say about the rows is read from the registry: other rows, other notes. The
   * expectations are spelled out for the standard registry so that a reader sees the real text.
   */
  @Test
  void theNotesFollowTheRegistry() {
    List<String> notes = CryptoRegistry.notes(standard);
    LinkSuite link = Protocol23Suites.link();
    String keyAgreement = link.keyAgreement().algId().toString();

    assertThat(notes.get(1))
        .contains(
            "algorithm "
                + keyAgreement
                + " "
                + standard.algorithmName(link.keyAgreement().algId()).orElseThrow()
                + ".")
        .contains("0x0181 X25519");
    assertThat(notes.get(2)).contains("The signature scheme S-C is one algorithm producing raw");
    assertThat(notes.get(3)).contains("; E-C1 is listed");
    assertThat(notes.get(4)).contains("the layer: 0x01 LINK, 0x02 ONION, 0x03 E2E.");
    assertThat(notes.get(6)).startsWith("Suite ids 0xFF00-0xFFFF are test-only");
    assertThat(notes.get(7))
        .startsWith("The LINK row 0x0100 L-P23 is the link of protocol 23")
        .contains("L-C1 (0x0101) and L-C2 (0x0102) are reserved ids")
        .contains("L-H1 (0x0111) and L-H2 (0x0112)")
        .contains("RP-MLKEM1024-X25519 (algorithm 0x0120)");
    assertThat(notes.get(8))
        .isEqualTo(
            "Algorithms are addressed by the pair (id, role), suites by id. Algorithm ids and"
                + " suite ids are separate namespaces, so one number can name both: 0x0201 is"
                + " Ed25519 (RFC 8032) in the algorithm table and O-C1 in the suite table.");
    assertThat(notes.get(9)).contains("notes, purpose and usedFor are informative");
    assertThat(notes.get(10))
        .contains("limits, lifetimes, signatureSets, anchorSets, fixedPurpose")
        .contains("A mirror compares values exactly and fails on an unknown key")
        .contains("does not raise formatVersion but needs a mirror sync");
    assertThat(notes.get(0))
        .startsWith("Registry phase 1: the suites and the signature scheme are exactly what")
        .contains("the phase becomes 2 when the protocol-24 suite rows arrive");
    assertThat(notes.get(11))
        .startsWith("values.signatureSets (protocol 24, SPEC-crypto-agility 2.3)")
        .contains(
            "\"rp-sig-v1\" || u8(len(context)) || context || u16(n) || u16(alg_id_1) ..."
                + " u16(alg_id_n) || message")
        .endsWith(
            "Set names are a namespace of their own, apart from the signature scheme: the"
                + " signature set S-C (rp-sig-v1) is not the signature scheme S-C (raw).");
    assertThat(notes).hasSize(12);

    List<String> withFakeRows = CryptoRegistry.notes(TestSuites.registry());
    assertThat(withFakeRows.get(1))
        .contains("algorithm 0x0181 X25519", ", 0xFF81 Fake DH (test-only).");
    assertThat(withFakeRows.get(3)).contains("; E-C1, E-FAKE is listed");
    assertThat(withFakeRows.get(7)).startsWith("The LINK row 0x0100 L-P23 is");
  }

  /**
   * Review 02-7: the LINK note lists the LINK rows from the registry but calls all of them "the
   * link of protocol 23 (raw X25519)" in fixed text. That claim is checked here: the LINK rows are
   * exactly protocol 23's link, over raw X25519, and the note names exactly them. A phase-2 L-C1
   * row turns this red until the note is rewritten.
   */
  @Test
  void theLinkNoteNamesExactlyTheLinkRows_whichAreProtocol23sLinkOverRawX25519() {
    List<SuiteId> links =
        standard.suites().stream()
            .filter(suite -> suite.layer() == Layer.LINK && !suite.id().isTestOnly())
            .map(Suite::id)
            .toList();
    LinkSuite protocol23 = Protocol23Suites.link();

    assertThat(links)
        .as("rewrite the LINK note of CryptoRegistry.notes when another LINK row arrives")
        .containsExactly(protocol23.id());
    assertThat(standard.algorithmName(protocol23.keyAgreement().algId()).orElseThrow())
        .contains("X25519")
        .contains("raw");
    assertThat(CryptoRegistry.notes(standard).get(7))
        .startsWith(
            "The LINK row "
                + protocol23.id()
                + " "
                + protocol23.name()
                + " is the link of protocol 23 (raw X25519)");
  }

  /**
   * The statements of the notes that are not read from the registry: no suite uses a KEM, and the
   * X25519 DHKEM {@code 0x0101} in particular is not among the shipped algorithms.
   */
  @Test
  void noKemAndNoDhkemIsShippedAsTheNotesSay() {
    JsonObject root = JsonParser.parseString(CryptoRegistry.renderJson(standard)).getAsJsonObject();

    assertThat(CryptoRegistry.notes(standard).get(1))
        .contains("No suite uses a KEM yet (format 2 has the role KEM")
        .contains("X25519 DHKEM (0x0101");
    assertThat(ids(root.getAsJsonArray("algorithms"))).doesNotContain("0x0101");
    assertThat(ids(root.getAsJsonArray("suites")))
        .as("L-C1 and L-C2 are reserved, not shipped")
        .doesNotContain("0x0101", "0x0102");
    for (JsonElement algorithm : root.getAsJsonArray("algorithms")) {
      assertThat(algorithm.getAsJsonObject().get("role").getAsString()).isNotEqualTo("KEM");
    }
    for (JsonElement suite : root.getAsJsonArray("suites")) {
      assertThat(suite.getAsJsonObject().getAsJsonObject("keyAgreement").get("role").getAsString())
          .isEqualTo("DH");
    }
  }

  /** The two bounds in the file are exactly the range {@code SuiteId.isTestOnly()} accepts. */
  @Test
  void theTestOnlyRangeInTheFileIsTheOneSuiteIdEnforces() {
    int first = Integer.decode(CryptoRegistry.firstTestOnlySuiteId().toString());
    int last = Integer.decode(CryptoRegistry.lastTestOnlySuiteId().toString());

    assertThat(first).isLessThanOrEqualTo(last);
    for (int value = 0; value <= 0xFFFF; value++) {
      assertThat(SuiteId.of(value).isTestOnly())
          .as("0x%04X", value)
          .isEqualTo(first <= value && value <= last);
    }
    JsonObject range =
        JsonParser.parseString(CryptoRegistry.renderJson(standard))
            .getAsJsonObject()
            .getAsJsonObject("testOnlySuiteIds");
    assertThat(Integer.decode(range.get("first").getAsString())).isEqualTo(first);
    assertThat(Integer.decode(range.get("last").getAsString())).isEqualTo(last);
  }

  /**
   * {@code "signatureEncoding": "raw"} means: what travels is the signer's output as it is, of
   * exactly the signature length the algorithm table gives, and the verifier takes it as it is.
   */
  @Test
  void rawSignatureEncodingIsWhatTheSchemeProduces() throws Exception {
    for (SuiteRegistry registry : List.of(standard, TestSuites.registry())) {
      JsonObject root =
          JsonParser.parseString(CryptoRegistry.renderJson(registry)).getAsJsonObject();
      JsonObject entry = root.getAsJsonArray("signatureSchemes").get(0).getAsJsonObject();
      SignatureScheme scheme = registry.signature();
      String algId = scheme.algId().toString();
      int signatureLength = -1;
      for (JsonElement algorithm : root.getAsJsonArray("algorithms")) {
        JsonObject row = algorithm.getAsJsonObject();
        if (row.get("id").getAsString().equals(algId)
            && row.get("role").getAsString().equals("SIG")) {
          signatureLength = row.getAsJsonObject("lengths").get("signature").getAsInt();
        }
      }
      byte[] message = "raw signature encoding".getBytes(StandardCharsets.UTF_8);
      KeyPair keys = scheme.signer().generateKeyPair();

      byte[] signature = scheme.signer().sign(keys.privateKey(), message);

      assertThat(entry.get("signatureEncoding").getAsString())
          .isEqualTo(CryptoRegistry.SIGNATURE_ENCODING_RAW)
          .isEqualTo("raw");
      assertThat(entry.getAsJsonArray("algorithms")).hasSize(1);
      assertThat(signature).hasSize(signatureLength);
      assertThat(scheme.verifier().verify(keys.publicKey(), message, signature)).isTrue();
    }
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
    for (String section : List.of("signatureSets", "anchorSets")) {
      root.getAsJsonObject("values")
          .getAsJsonObject(section)
          .entrySet()
          .forEach(
              set ->
                  set.getValue()
                      .getAsJsonArray()
                      .forEach(id -> assertThat(known).contains(id.getAsString())));
    }
    assertThat(known).isSorted().doesNotHaveDuplicates();
  }

  /**
   * The registry formats and orders ids itself, from the u16 the codec writes, so {@code
   * toString()} (a log format) can change without changing the files. Sign bit and both ends of the
   * range included.
   */
  @Test
  void theRegistryFormatsIdsFromTheirEncodingNotFromToString() {
    for (int value : new int[] {0x0000, 0x0181, 0x7FFF, 0x8000, 0xFF01, 0xFFFF}) {
      String expected = String.format("0x%04X", value);
      assertThat(RegistryAlgorithms.hex(AlgId.of(value))).isEqualTo(expected);
      assertThat(RegistryAlgorithms.hex(SuiteId.of(value))).isEqualTo(expected);
      assertThat(RegistryAlgorithms.u16(AlgId.of(value))).isEqualTo(value);
    }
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
