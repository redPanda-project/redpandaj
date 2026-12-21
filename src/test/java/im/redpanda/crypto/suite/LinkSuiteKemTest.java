package im.redpanda.crypto.suite;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import im.redpanda.crypto.SuiteId;
import org.junit.jupiter.api.Test;

/**
 * A LINK row carries exactly one of a {@code DiffieHellman} or a {@code Kem} (SPEC-crypto-agility
 * §8), and the registry renders a KEM row with role {@code KEM} (format version 2).
 */
class LinkSuiteKemTest {

  private static final SuiteId KEM_SUITE_ID = SuiteId.of(0xFF02);

  private final LinkSuite protocol23 = Protocol23Suites.link();

  private LinkSuite kemLink() {
    return LinkSuite.overKem(
        KEM_SUITE_ID,
        "L-FAKE-KEM",
        new FakeKem(),
        TestSuites.FAKE_AEAD,
        TestSuites.FAKE_KDF,
        "Test-only KEM link");
  }

  @Test
  void aDhRowKeepsItsDiffieHellmanAndHasNoKem() {
    assertThat(protocol23.usesKem()).isFalse();
    assertThat(protocol23.keyAgreement()).isNotNull();
    assertThatThrownBy(protocol23::kem)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("L-P23");
  }

  @Test
  void aKemRowHasItsKemAndNoDiffieHellman() {
    LinkSuite link = kemLink();

    assertThat(link.usesKem()).isTrue();
    assertThat(link.kem().algId()).isEqualTo(FakeKem.ALG_ID);
    assertThatThrownBy(link::keyAgreement)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("L-FAKE-KEM");
  }

  @Test
  void exactlyOneKeyAgreementIsRequired() {
    assertThatThrownBy(
            () ->
                new LinkSuite(
                    KEM_SUITE_ID,
                    "L-X",
                    null,
                    null,
                    protocol23.aead(),
                    protocol23.kdf(),
                    "neither"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("exactly one");
    assertThatThrownBy(
            () ->
                new LinkSuite(
                    KEM_SUITE_ID,
                    "L-X",
                    protocol23.keyAgreement(),
                    new FakeKem(),
                    protocol23.aead(),
                    protocol23.kdf(),
                    "both"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("exactly one");
    assertThatThrownBy(
            () ->
                LinkSuite.overKem(
                    KEM_SUITE_ID, "L-X", null, protocol23.aead(), protocol23.kdf(), "no kem"))
        .isInstanceOf(NullPointerException.class);
  }

  @Test
  void theRegistryRendersAKemRowWithRoleKemAndItsFiveLengths() {
    SuiteRegistry registry =
        SuiteRegistry.builder()
            .from(TestSuites.registry())
            .allowTestOnlySuites()
            .algorithm(FakeKem.ALG_ID, "Fake KEM (test-only)")
            .link(kemLink())
            .build();

    String markdown = CryptoRegistry.renderMarkdown(registry);
    assertThat(markdown)
        .contains(
            "| `0xFF82` | Fake KEM (test-only) | KEM | publicKey 41, privateKey 42, seed 43,"
                + " ciphertext 44, sharedSecret 45 |")
        .contains("| `0xFF02` | L-FAKE-KEM | LINK | KEM `0xFF82` | `0xFF31` | `0xFF41` |")
        .contains("| `0x0100` | L-P23 | LINK | DH `0x0181` |");

    JsonObject root = JsonParser.parseString(CryptoRegistry.renderJson(registry)).getAsJsonObject();
    JsonObject kem =
        root.getAsJsonArray("algorithms").asList().stream()
            .map(element -> element.getAsJsonObject())
            .filter(row -> row.get("id").getAsString().equals("0xFF82"))
            .findFirst()
            .orElseThrow();
    assertThat(kem.get("role").getAsString()).isEqualTo("KEM");
    assertThat(kem.getAsJsonObject("lengths").toString())
        .isEqualTo(
            "{\"publicKey\":41,\"privateKey\":42,\"seed\":43,\"ciphertext\":44,\"sharedSecret\":45}");
    JsonObject suite =
        root.getAsJsonArray("suites").asList().stream()
            .map(element -> element.getAsJsonObject())
            .filter(row -> row.get("name").getAsString().equals("L-FAKE-KEM"))
            .findFirst()
            .orElseThrow();
    assertThat(suite.getAsJsonObject("keyAgreement").get("role").getAsString()).isEqualTo("KEM");
    assertThat(suite.getAsJsonObject("keyAgreement").getAsJsonArray("algorithms").toString())
        .isEqualTo("[\"0xFF82\"]");
    assertThat(CryptoRegistry.notes(registry).get(1))
        .isEqualTo(
            "Key agreement of every DH row is a raw Diffie-Hellman whose shared secret always"
                + " goes through the suite's KDF: algorithm 0x0181 X25519 Diffie-Hellman (raw, RFC"
                + " 7748), 0xFF81 Fake DH (test-only). Key agreement of every KEM row is a KEM:"
                + " algorithm 0xFF82 Fake KEM (test-only).");
  }

  /** Without a KEM row the key agreement note says so; with one it never does. */
  @Test
  void theKeyAgreementNoteNamesAKemOnlyWhenARowUsesOne() {
    assertThat(CryptoRegistry.notes(TestSuites.standardRegistry()).get(1))
        .isEqualTo(
            "Key agreement of every suite is a raw Diffie-Hellman whose shared secret always goes"
                + " through the suite's KDF: algorithm 0x0181 X25519 Diffie-Hellman (raw, RFC"
                + " 7748). No suite uses a KEM yet (format 2 has the role KEM for the protocol-24"
                + " rows); in particular the X25519 DHKEM (0x0101 in SPEC-crypto-agility 2.2) is"
                + " not shipped.");
  }
}
