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
import im.redpanda.crypto.SuiteId;
import im.redpanda.dht.ChannelDht;
import im.redpanda.mailbox.OhDht;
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

  /** The records of protocol 24 keep the sizes of the records of protocol 23. */
  @Test
  void theDhtRecordSizesAreThoseOfTheRecordsInUse() {
    assertEquals(ChannelDht.RECORD_SIZE_BYTES, DhtRecordLimits.STANDARD.channelRecordBytes());
    assertEquals(OhDht.RECORD_SIZE_BYTES, DhtRecordLimits.STANDARD.mailboxRecordBytes());
  }

  @Test
  void theMarkdownEndsWithTheValuesSection() {
    assertThat(CryptoRegistry.renderMarkdown(standard))
        .contains("(format version 2)")
        .endsWith(
            "\n## Values\n\n- limits: signedKeyBundleMaxBytes 57344, powNonceBytes 8,"
                + " powLeadingZeroBits 8, bundleMaxKemKeys 8, bundleMaxSigKeys 8,"
                + " bundleMaxAnchorSigs 8, bundleMaxSuites 16, nodeBundleCacheMaxEntries 256,"
                + " nodeBundleTombstoneMaxEntries 65536, nodeBundleNegativeCacheMaxEntries 4096,"
                + " signedPolicyMaxBytes 40960, policyMaxRules 64, policyMaxSigSets 8,"
                + " policyMaxSigSetAlgorithms 8, handshakeIdentityMaxBytes 65536,"
                + " handshakeVerifyMaxBytes 65536, handshakeOfferMaxBytes 49152,"
                + " handshakeAlertMaxBytes 49152, handshakeMessageMaxBytes 4096,"
                + " handshakeEarlyFramesMaxBytes 65536, bundleFetchesPerConnectionAndDay 256,"
                + " dhtChannelRecordBytes 1024, dhtMailboxRecordBytes 256\n"
                + "- lifetimes: bundleMaxLifetimeSeconds 2592000, bundleNotAfterToleranceSeconds"
                + " 86400, bundleRenewAfterSeconds 1296000, nodeBundleNegativeCacheSeconds 600,"
                + " handshakeDeadlineSeconds 10, returnPathMaxLifetimeSeconds 86400\n"
                + "- signatureSets: S-C"
                + " [`0x0201`], S-H [`0x0201` `0x0203`]\n- anchorSets: anchor-node-v1 [`0x0201`"
                + " `0x0203` `0x0210`]\n- fixedPurpose: fingerprint `0x0501`, proofOfWork"
                + " `0x0501`, negativeCache `0x0501`, updateDigest `0x0502`, nodeSeedExpansion"
                + " `0x0501`\n- rootProfiles: root-v1 {id `0x0001`, algorithms [`0x0201` `0x0210`],"
                + " use `rotation`}, root-testnet {id `0x8001`, algorithms [`0x0201` `0x0210`], use"
                + " `testnet`}\n");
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
        .containsExactly(
            "0x0100", "0x0111", "0x0112", "0xFF01", "0x0201", "0x0202", "0xFF01", "0x0301",
            "0xFF01");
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
        .endsWith("}\n");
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
        .containsExactly(
            "limits", "lifetimes", "signatureSets", "anchorSets", "fixedPurpose", "rootProfiles");
    JsonObject values = root.getAsJsonObject("values");
    assertThat(values.getAsJsonObject("limits").toString())
        .isEqualTo(
            "{\"signedKeyBundleMaxBytes\":57344,\"powNonceBytes\":8,\"powLeadingZeroBits\":8,"
                + "\"bundleMaxKemKeys\":8,\"bundleMaxSigKeys\":8,\"bundleMaxAnchorSigs\":8,"
                + "\"bundleMaxSuites\":16,\"nodeBundleCacheMaxEntries\":256,"
                + "\"nodeBundleTombstoneMaxEntries\":65536,"
                + "\"nodeBundleNegativeCacheMaxEntries\":4096,"
                + "\"signedPolicyMaxBytes\":40960,\"policyMaxRules\":64,\"policyMaxSigSets\":8,"
                + "\"policyMaxSigSetAlgorithms\":8,\"handshakeIdentityMaxBytes\":65536,"
                + "\"handshakeVerifyMaxBytes\":65536,\"handshakeOfferMaxBytes\":49152,"
                + "\"handshakeAlertMaxBytes\":49152,\"handshakeMessageMaxBytes\":4096,"
                + "\"handshakeEarlyFramesMaxBytes\":65536,"
                + "\"bundleFetchesPerConnectionAndDay\":256,"
                + "\"dhtChannelRecordBytes\":1024,\"dhtMailboxRecordBytes\":256}");
    assertThat(values.getAsJsonObject("rootProfiles").toString())
        .isEqualTo(
            "{\"root-v1\":{\"id\":\"0x0001\",\"algorithms\":[\"0x0201\",\"0x0210\"],"
                + "\"use\":\"rotation\"},\"root-testnet\":{\"id\":\"0x8001\","
                + "\"algorithms\":[\"0x0201\",\"0x0210\"],\"use\":\"testnet\"}}");
    assertThat(values.getAsJsonObject("lifetimes").toString())
        .isEqualTo(
            "{\"bundleMaxLifetimeSeconds\":2592000,\"bundleNotAfterToleranceSeconds\":86400,"
                + "\"bundleRenewAfterSeconds\":1296000,\"nodeBundleNegativeCacheSeconds\":600,"
                + "\"handshakeDeadlineSeconds\":10,\"returnPathMaxLifetimeSeconds\":86400}");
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
    assertThat(root.get("phase").getAsInt()).isEqualTo(CryptoRegistry.PHASE).isEqualTo(2);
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
            "0x0120", "0x0181", "0x0201", "0x0203", "0x0210", "0x0301", "0x0302", "0x0401",
            "0x0402", "0x0501", "0x0502");
    LinkSuite link = Protocol23Suites.link();
    LinkSuite lh2 = standard.link(StandardSuites.L_H2).orElseThrow();
    JsonObject hybridKem = algorithms.get(0).getAsJsonObject();
    assertThat(hybridKem.get("role").getAsString()).isEqualTo("KEM");
    assertThat(hybridKem.get("name").getAsString()).startsWith("RP-MLKEM1024-X25519");
    assertLengths(
        hybridKem,
        "publicKey",
        lh2.kem().publicKeyLength(),
        "privateKey",
        lh2.kem().privateKeyLength(),
        "seed",
        lh2.kem().seedLength(),
        "ciphertext",
        lh2.kem().ciphertextLength(),
        "sharedSecret",
        lh2.kem().sharedSecretLength());
    JsonObject x25519 = algorithms.get(1).getAsJsonObject();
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
    JsonObject ed25519 = algorithms.get(2).getAsJsonObject();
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
    for (int i = 3; i <= 4; i++) {
      JsonObject postQuantum = algorithms.get(i).getAsJsonObject();
      assertThat(postQuantum.get("role").getAsString()).isEqualTo("SIG");
      assertThat(postQuantum.get("name").getAsString()).containsAnyOf("ML-DSA-87", "SLH-DSA");
    }
    JsonObject aes = algorithms.get(5).getAsJsonObject();
    assertThat(aes.get("role").getAsString()).isEqualTo("AEAD");
    assertLengths(
        aes,
        "key",
        link.aead().keyLength(),
        "nonce",
        link.aead().nonceLength(),
        "tag",
        link.aead().tagLength());
    JsonObject chaCha = algorithms.get(6).getAsJsonObject();
    assertThat(chaCha.get("role").getAsString()).isEqualTo("AEAD");
    assertLengths(
        chaCha,
        "key",
        lh2.aead().keyLength(),
        "nonce",
        lh2.aead().nonceLength(),
        "tag",
        lh2.aead().tagLength());
    JsonObject hkdf = algorithms.get(7).getAsJsonObject();
    assertThat(hkdf.get("role").getAsString()).isEqualTo("KDF");
    assertLengths(hkdf, "hash", link.kdf().hashLength(), "maxExpand", link.kdf().maxExpandLength());
    JsonObject hkdfSha512 = algorithms.get(8).getAsJsonObject();
    assertThat(hkdfSha512.get("role").getAsString()).isEqualTo("KDF");
    assertLengths(
        hkdfSha512, "hash", lh2.kdf().hashLength(), "maxExpand", lh2.kdf().maxExpandLength());
    String[] fixedPurposes = {"fingerprint", "updateDigest"};
    for (int i = 0; i < fixedPurposes.length; i++) {
      JsonObject digest = algorithms.get(9 + i).getAsJsonObject();
      assertThat(digest.get("role").getAsString()).isEqualTo("HASH");
      assertLengths(
          digest, "hash", standard.fixedPurposeDigest(fixedPurposes[i]).orElseThrow().length());
    }

    JsonArray suites = root.getAsJsonArray("suites");
    assertThat(ids(suites))
        .containsExactly("0x0100", "0x0111", "0x0112", "0x0201", "0x0202", "0x0301");
    String[] names = {"L-P23", "L-H1", "L-H2", "O-C1", "O-C2", "E-C1"};
    String[] layers = {"LINK", "LINK", "LINK", "ONION", "ONION", "E2E"};
    String[] roles = {"DH", "KEM", "KEM", "DH", "DH", "DH"};
    String[] keyAgreements = {"0x0181", "0x0120", "0x0120", "0x0181", "0x0181", "0x0181"};
    String[] aeads = {"0x0301", "0x0301", "0x0302", "0x0301", "0x0302", "0x0301"};
    String[] kdfs = {"0x0401", "0x0402", "0x0402", "0x0401", "0x0402", "0x0401"};
    int[] cellSizes = {0, 0, 0, 2048, 2048, 0};
    for (int i = 0; i < suites.size(); i++) {
      JsonObject suite = suites.get(i).getAsJsonObject();
      assertThat(suite.keySet())
          .containsExactly(
              "id", "name", "layer", "keyAgreement", "aead", "kdf", "sizes", "purpose");
      assertThat(suite.get("name").getAsString()).isEqualTo(names[i]);
      assertThat(suite.get("layer").getAsString()).isEqualTo(layers[i]);
      JsonObject keyAgreement = suite.getAsJsonObject("keyAgreement");
      assertThat(keyAgreement.get("role").getAsString()).as(names[i]).isEqualTo(roles[i]);
      assertThat(keyAgreement.getAsJsonArray("algorithms").toString())
          .as(names[i])
          .isEqualTo("[\"" + keyAgreements[i] + "\"]");
      assertThat(suite.get("aead").getAsString()).as(names[i]).isEqualTo(aeads[i]);
      assertThat(suite.get("kdf").getAsString()).as(names[i]).isEqualTo(kdfs[i]);
      assertThat(suite.get("purpose").getAsString()).isNotBlank();
      JsonObject sizes = suite.getAsJsonObject("sizes");
      if (cellSizes[i] == 0) {
        assertThat(sizes.keySet()).as(names[i]).isEmpty();
      } else {
        assertThat(sizes.get("cellSize").getAsInt()).as(names[i]).isEqualTo(cellSizes[i]);
      }
    }
    assertThat(suites.get(3).getAsJsonObject().getAsJsonObject("sizes").get("cellSize").getAsInt())
        .isEqualTo(Protocol23Suites.onion().cellSize());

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
        .contains("0x0181 X25519")
        .startsWith("Key agreement of every DH row is a raw Diffie-Hellman")
        .endsWith(
            "Key agreement of every KEM row is a KEM whose shared secret always goes through the"
                + " suite's KDF: algorithm 0x0120 RP-MLKEM1024-X25519 (named hybrid KEM,"
                + " ML-KEM-1024 + raw X25519). The X25519 DHKEM (0x0101 in SPEC-crypto-agility"
                + " 2.2) is not shipped.")
        .doesNotContain("No suite uses a KEM");
    assertThat(notes.get(2)).contains("The signature scheme S-C is one algorithm producing raw");
    assertThat(notes.get(3)).contains("; E-C1 is listed");
    assertThat(notes.get(4)).contains("the layer: 0x01 LINK, 0x02 ONION, 0x03 E2E.");
    assertThat(notes.get(6)).startsWith("Suite ids 0xFF00-0xFFFF are test-only");
    assertThat(notes.get(7))
        .startsWith("The LINK row 0x0100 L-P23 is the link of protocol 23")
        .contains("L-C1 (0x0101) and L-C2 (0x0102) are reserved ids")
        .contains(
            "protocol 24 uses 0x0111 L-H1, 0x0112 L-H2 over the KEM of the key agreement note,"
                + " registered but unused until protocol 24.");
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
        .isEqualTo(
            "Registry phase 2: the suites L-P23, O-C1, E-C1 and the signature scheme are what the"
                + " node runs today under protocol 23 (MS-CA phase 1, crypto core). The"
                + " protocol-24 suites L-H1, L-H2, O-C2, the protocol-24 signature sets and the"
                + " anchor sets in values (MS-CA phase 2) are registered but unused until protocol"
                + " 24; the algorithms they need are rows of the algorithm table. Further"
                + " post-quantum and drill rows arrive with their phases.");
    assertThat(notes.get(11))
        .startsWith("values.signatureSets (protocol 24, SPEC-crypto-agility 2.3)")
        .contains(
            "\"rp-sig-v1\" || u8(len(context)) || context || u16(n) || u16(alg_id_1) ..."
                + " u16(alg_id_n) || message")
        .endsWith(
            "Set names are a namespace of their own, apart from the signature scheme: the"
                + " signature set S-C (rp-sig-v1) is not the signature scheme S-C (raw).");
    assertThat(notes.get(12))
        .startsWith("Identity key bundles")
        .contains("powNonceBytes is an exact length")
        .endsWith(
            "bundleRenewAfterSeconds is a rule for the issuer of a bundle only; no receiver"
                + " checks it.");
    assertThat(notes.get(13))
        .startsWith("values.rootProfiles")
        .contains(
            "Ids 1..0x7FFF are the rotation, 0x8000..0xFFFF are testnet profiles, every other"
                + " value is invalid.")
        .contains("policyMaxSigSetAlgorithms bounds both")
        .contains("the entries of root_sigs")
        .contains("over \"rp-policy-v1\" || policy bytes");
    assertThat(notes).hasSize(17);
    assertThat(notes.get(16))
        .startsWith("DHT records")
        .contains("dhtChannelRecordBytes long")
        .contains("exactly dhtMailboxRecordBytes.");
    assertThat(notes.get(15))
        .startsWith("Key bundle exchange")
        .contains("bundleFetchesPerConnectionAndDay");
    assertThat(notes.get(14))
        .contains("this binds nodes and light clients that dial")
        .contains("has a length of the value minus 5")
        .contains("it ends when the client's Finished is accepted")
        .contains("until it has opened the first traffic frame of the node");

    List<String> withFakeRows = CryptoRegistry.notes(TestSuites.registry());
    assertThat(withFakeRows.get(1))
        .contains("algorithm 0x0181 X25519", ", 0xFF81 Fake DH (test-only).");
    assertThat(withFakeRows.get(3)).contains("; E-C1, E-FAKE is listed");
    assertThat(withFakeRows.get(7)).startsWith("The LINK row 0x0100 L-P23 is");
  }

  /**
   * Review 02-7: the LINK note lists the LINK rows from the registry and says in fixed text that
   * the DH rows are the link of protocol 23 (raw X25519) and the others the protocol-24 rows over a
   * KEM, unused until protocol 24. Checked here: the DH LINK row is exactly protocol 23's link over
   * raw X25519, every other LINK row is over a KEM and is not what protocol 23 uses, and the note
   * names exactly them.
   */
  @Test
  void theLinkNoteNamesExactlyTheLinkRows_protocol23sDhLinkAndTheUnusedKemRows() {
    List<LinkSuite> links =
        standard.suites().stream()
            .filter(suite -> suite instanceof LinkSuite && !suite.id().isTestOnly())
            .map(LinkSuite.class::cast)
            .toList();
    LinkSuite protocol23 = Protocol23Suites.link();

    assertThat(links.stream().filter(link -> !link.usesKem()).map(LinkSuite::id))
        .as("rewrite the LINK note of CryptoRegistry.notes when another DH LINK row arrives")
        .containsExactly(protocol23.id());
    List<LinkSuite> kemLinks = links.stream().filter(LinkSuite::usesKem).toList();
    assertThat(kemLinks).extracting(LinkSuite::name).containsExactly("L-H1", "L-H2");
    assertThat(kemLinks).noneMatch(link -> StandardSuites.PROTOCOL_23_ROWS.contains(link.id()));
    assertThat(standard.algorithmName(protocol23.keyAgreement().algId()).orElseThrow())
        .contains("X25519")
        .contains("raw");
    assertThat(CryptoRegistry.notes(standard).get(7))
        .startsWith(
            "The LINK row "
                + protocol23.id()
                + " "
                + protocol23.name()
                + " is the link of protocol 23 (raw X25519)")
        .contains("protocol 24 uses 0x0111 L-H1, 0x0112 L-H2 over the KEM");
  }

  /**
   * The statements of the notes that are not read from the registry: the X25519 DHKEM {@code
   * 0x0101} is not among the shipped algorithms, L-C1 and L-C2 are not shipped, and the only KEM is
   * the one of the KEM LINK rows; every other suite is a DH row.
   */
  @Test
  void noDhkemIsShippedAndOnlyTheKemLinkRowsUseAKemAsTheNotesSay() {
    JsonObject root = JsonParser.parseString(CryptoRegistry.renderJson(standard)).getAsJsonObject();

    assertThat(CryptoRegistry.notes(standard).get(1))
        .contains("X25519 DHKEM (0x0101 in SPEC-crypto-agility 2.2) is not shipped");
    assertThat(ids(root.getAsJsonArray("algorithms"))).doesNotContain("0x0101");
    assertThat(ids(root.getAsJsonArray("suites")))
        .as("L-C1 and L-C2 are reserved, not shipped")
        .doesNotContain("0x0101", "0x0102");
    List<String> kemAlgorithms = new ArrayList<>();
    for (JsonElement algorithm : root.getAsJsonArray("algorithms")) {
      if (algorithm.getAsJsonObject().get("role").getAsString().equals("KEM")) {
        kemAlgorithms.add(algorithm.getAsJsonObject().get("id").getAsString());
      }
    }
    assertThat(kemAlgorithms).containsExactly("0x0120");
    for (JsonElement element : root.getAsJsonArray("suites")) {
      JsonObject suite = element.getAsJsonObject();
      String role = suite.getAsJsonObject("keyAgreement").get("role").getAsString();
      boolean kemLink =
          suite.get("layer").getAsString().equals("LINK")
              && List.of("L-H1", "L-H2").contains(suite.get("name").getAsString());
      assertThat(role).as(suite.get("name").getAsString()).isEqualTo(kemLink ? "KEM" : "DH");
    }
  }

  /** The numbers are read from the registry the code uses, not written down a second time. */
  @Test
  void theLimitsAndLifetimesFollowTheRegistry() {
    SuiteRegistry other =
        SuiteRegistry.builder()
            .from(standard)
            .bundleLimits(
                new BundleLimits(
                    101, 103, 107, 61, 109, 113, 127, 131, 137, 139, 149, 151, 157, 163))
            .policyLimits(new PolicyLimits(167, 173, 179, 181))
            .maxReturnPathLifetimeSeconds(191)
            .rootProfile(
                new RootSignatureSet(
                    0x7FFF, "root-other", standard.rootProfile(1).orElseThrow().members()))
            .rootProfile(
                new RootSignatureSet(
                    0x8000, "root-lab", standard.rootProfile(1).orElseThrow().members()))
            .build();

    JsonObject values =
        JsonParser.parseString(CryptoRegistry.renderJson(other))
            .getAsJsonObject()
            .getAsJsonObject("values");

    assertThat(numbers(values.getAsJsonObject("limits")))
        .containsExactly(
            101L,
            109L,
            113L,
            127L,
            131L,
            137L,
            139L,
            149L,
            151L,
            157L,
            167L,
            173L,
            179L,
            181L,
            // the handshake limits are the build's, not a value of this registry
            65536L,
            65536L,
            49152L,
            49152L,
            4096L,
            65536L,
            // nor is the bundle fetch limit
            256L,
            // nor are the DHT record sizes
            1024L,
            256L);
    JsonObject profiles = values.getAsJsonObject("rootProfiles");
    assertThat(profiles.getAsJsonObject("root-other").get("id").getAsString()).isEqualTo("0x7FFF");
    assertThat(profiles.getAsJsonObject("root-other").get("use").getAsString())
        .isEqualTo("rotation");
    assertThat(profiles.getAsJsonObject("root-lab").get("id").getAsString()).isEqualTo("0x8000");
    assertThat(profiles.getAsJsonObject("root-lab").get("use").getAsString()).isEqualTo("testnet");
    assertThat(numbers(values.getAsJsonObject("lifetimes")))
        .containsExactly(103L, 107L, 61L, 163L, 10L, 191L);
    // no component is left out
    assertThat(values.getAsJsonObject("limits").size() + values.getAsJsonObject("lifetimes").size())
        .isEqualTo(
            BundleLimits.class.getRecordComponents().length
                + PolicyLimits.class.getRecordComponents().length
                + HandshakeLimits.class.getRecordComponents().length
                + BundleFetchLimits.class.getRecordComponents().length
                + DhtRecordLimits.class.getRecordComponents().length
                // and the return path lifetime, which is a value of its own
                + 1);
  }

  /** The checked-in JSON holds exactly the root profiles and policy limits of the Java registry. */
  @Test
  void theCheckedInRootProfilesAndPolicyLimitsAreTheRegistrys() throws IOException {
    JsonObject values =
        JsonParser.parseString(resource(CryptoRegistry.JSON_RESOURCE))
            .getAsJsonObject()
            .getAsJsonObject("values");

    JsonObject limits = values.getAsJsonObject("limits");
    PolicyLimits policy = standard.policyLimits();
    assertThat(limits.keySet().stream().filter(name -> name.matches(".*[pP]olicy.*")))
        .containsExactly(
            "signedPolicyMaxBytes",
            "policyMaxRules",
            "policyMaxSigSets",
            "policyMaxSigSetAlgorithms");
    assertThat(limits.get("signedPolicyMaxBytes").getAsInt())
        .isEqualTo(policy.maxSignedPolicyBytes());
    assertThat(limits.get("policyMaxRules").getAsInt()).isEqualTo(policy.maxRules());
    assertThat(limits.get("policyMaxSigSets").getAsInt()).isEqualTo(policy.maxSigSets());
    assertThat(limits.get("policyMaxSigSetAlgorithms").getAsInt())
        .isEqualTo(policy.maxSigSetAlgorithms());

    JsonObject profiles = values.getAsJsonObject("rootProfiles");
    assertThat(profiles.keySet())
        .containsExactlyElementsOf(
            standard.rootProfiles().values().stream().map(RootSignatureSet::name).toList());
    for (RootSignatureSet profile : standard.rootProfiles().values()) {
      JsonObject entry = profiles.getAsJsonObject(profile.name());
      assertThat(entry.keySet()).containsExactly("id", "algorithms", "use");
      assertThat(Integer.decode(entry.get("id").getAsString())).isEqualTo(profile.profileId());
      assertThat(entry.getAsJsonArray("algorithms").asList())
          .extracting(JsonElement::getAsString)
          .containsExactlyElementsOf(profile.algIds().stream().map(AlgId::toString).toList());
      assertThat(entry.get("use").getAsString())
          .isEqualTo(profile.testnet() ? "testnet" : "rotation");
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

  private static List<Long> numbers(JsonObject section) {
    return section.entrySet().stream().map(entry -> entry.getValue().getAsLong()).toList();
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
