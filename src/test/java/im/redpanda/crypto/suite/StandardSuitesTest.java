package im.redpanda.crypto.suite;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import im.redpanda.crypto.Aead;
import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.AlgorithmProvider;
import im.redpanda.crypto.DiffieHellman;
import im.redpanda.crypto.Digest;
import im.redpanda.crypto.Kdf;
import im.redpanda.crypto.Kem;
import im.redpanda.crypto.Layer;
import im.redpanda.crypto.Signer;
import im.redpanda.crypto.SuiteId;
import im.redpanda.crypto.Verifier;
import im.redpanda.routing.FlaschenpostV2;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;

/** {@link StandardSuites}: what phase 1 ships, and how a provider that cannot serve it fails. */
class StandardSuitesTest {

  private static final AlgId X25519_RAW = AlgId.of(0x0181);
  private static final AlgId ED25519 = AlgId.of(0x0201);
  private static final AlgId AES_256_GCM = AlgId.of(0x0301);
  private static final AlgId HKDF_SHA_256 = AlgId.of(0x0401);

  private final SuiteRegistry standard = TestSuites.standardRegistry();

  private static final List<Digest> STANDARD_DIGESTS =
      List.of(
          TestSuites.standardRegistry().fixedPurposeDigest("fingerprint").orElseThrow(),
          TestSuites.standardRegistry().fixedPurposeDigest("updateDigest").orElseThrow());

  @Test
  void fixedPurposeDigestsAreNamedRegistryValues() {
    assertThat(standard.fixedPurposeDigest("fingerprint").orElseThrow().algId())
        .isEqualTo(AlgId.of(0x0501));
    assertThat(standard.fixedPurposeDigest("proofOfWork").orElseThrow().algId())
        .isEqualTo(AlgId.of(0x0501));
    assertThat(standard.fixedPurposeDigest("negativeCache").orElseThrow().algId())
        .isEqualTo(AlgId.of(0x0501));
    assertThat(standard.fixedPurposeDigest("updateDigest").orElseThrow().algId())
        .isEqualTo(AlgId.of(0x0502));
    assertThat(standard.fixedPurposeDigest("sha3")).isEmpty();
    assertThat(standard.algorithmName(AlgId.of(0x0502))).contains("SHA-512 (FIPS 180-4)");
  }

  @Test
  void phaseOneShipsExactlyTodaysThreeSuitesAndOneSignatureScheme() {
    LinkSuite link = standard.link(SuiteId.of(0x0100)).orElseThrow();
    OnionSuite onion = standard.onion(SuiteId.of(0x0201)).orElseThrow();
    E2eSuite e2e = standard.e2e(SuiteId.of(0x0301)).orElseThrow();

    assertThat(standard.suites()).containsExactly(link, onion, e2e);
    assertThat(standard.link(SuiteId.of(0x0101)))
        .as("L-C1 (DHKEM, new handshake) arrives with phase 2; its id is never reused")
        .isEmpty();
    assertThat(standard.suites()).extracting(Suite::name).containsExactly("L-P23", "O-C1", "E-C1");
    assertThat(standard.suites())
        .extracting(Suite::layer)
        .containsExactly(Layer.LINK, Layer.ONION, Layer.E2E);
    for (Suite suite : standard.suites()) {
      assertThat(suite.id().layer()).contains(suite.layer());
      assertThat(RegistryAlgorithms.keyAgreementOf(suite).algId())
          .as("raw X25519, not the DHKEM 0x0101")
          .isEqualTo(X25519_RAW);
      assertThat(RegistryAlgorithms.aeadOf(suite).algId()).isEqualTo(AES_256_GCM);
      assertThat(RegistryAlgorithms.kdfOf(suite).algId()).isEqualTo(HKDF_SHA_256);
    }
    assertThat(RegistryAlgorithms.sizesOf(link)).isEmpty();
    assertThat(RegistryAlgorithms.sizesOf(e2e)).isEmpty();
    assertThat(RegistryAlgorithms.sizesOf(onion))
        .containsOnlyKeys("cellSize")
        .containsValue(onion.cellSize());

    SignatureScheme signature = standard.signature();
    assertThat(signature.name()).isEqualTo("S-C");
    assertThat(signature.algId()).isEqualTo(ED25519);
    assertThat(signature.verifier().algId()).isEqualTo(ED25519);
  }

  /**
   * The cell size is a registry value; routing still has its own constant until it is migrated.
   * Until then this is what keeps the two from drifting apart.
   */
  @Test
  void theOnionCellSizeIsTodaysGarlicPacketSize() {
    assertThat(Protocol23Suites.onion().cellSize()).isEqualTo(FlaschenpostV2.PACKET_SIZE);
  }

  @Test
  void theProductionPathRegistersNoTestOnlySuite() {
    assertThat(standard.suites()).noneMatch(suite -> suite.id().isTestOnly());
    assertThat(standard.link(TestSuites.FAKE_SUITE_ID)).isEmpty();
    assertThat(standard.onion(TestSuites.FAKE_SUITE_ID)).isEmpty();
    assertThat(standard.e2e(TestSuites.FAKE_SUITE_ID)).isEmpty();
  }

  @Test
  void aRegistryBuiltFromACompleteProviderEqualsTheStandardOne() {
    SuiteRegistry rebuilt = StandardSuites.registry(complete());

    assertThat(rebuilt.suites()).isEqualTo(standard.suites());
    assertThat(rebuilt.signature()).isEqualTo(standard.signature());
  }

  @Test
  void aMissingAlgorithmIsAClearStartupError() {
    StubProvider complete = complete();

    assertMissing(
        new StubProvider(null, complete.aead, complete.kdf, complete.signer, complete.verifier),
        "DH",
        "0x0181");
    assertMissing(
        new StubProvider(complete.dh, null, complete.kdf, complete.signer, complete.verifier),
        "AEAD",
        "0x0301");
    assertMissing(
        new StubProvider(complete.dh, complete.aead, null, complete.signer, complete.verifier),
        "KDF",
        "0x0401");
    assertMissing(
        new StubProvider(complete.dh, complete.aead, complete.kdf, null, complete.verifier),
        "SIG (signer)",
        "0x0201");
    assertMissing(
        new StubProvider(complete.dh, complete.aead, complete.kdf, complete.signer, null),
        "SIG (verifier)",
        "0x0201");
  }

  @Test
  void aProviderThatAnswersWithAnotherAlgorithmIsRejected() {
    StubProvider complete = complete();
    StubProvider lying =
        new StubProvider(
            complete.dh, complete.aead, TestSuites.FAKE_KDF, complete.signer, complete.verifier);

    assertThatThrownBy(() -> StandardSuites.registry(lying))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("0x0401")
        .hasMessageContaining("0xFF41")
        .hasMessageContaining(StubProvider.class.getName());
  }

  private static void assertMissing(StubProvider provider, String role, String algId) {
    assertThatThrownBy(() -> StandardSuites.registry(provider))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("no " + role + " implementation")
        .hasMessageContaining(algId)
        .hasMessageContaining(StubProvider.class.getName());
  }

  private StubProvider complete() {
    LinkSuite link = Protocol23Suites.link();
    SignatureScheme signature = standard.signature();
    return new StubProvider(
        link.keyAgreement(), link.aead(), link.kdf(), signature.signer(), signature.verifier());
  }

  /** Answers every lookup of a role with the one port it was given, or with nothing. */
  private record StubProvider(
      DiffieHellman dh, Aead aead, Kdf kdf, Signer signer, Verifier verifier)
      implements AlgorithmProvider {

    @Override
    public Optional<Kem> kem(AlgId algId) {
      return Optional.empty();
    }

    @Override
    public Optional<DiffieHellman> diffieHellman(AlgId algId) {
      return Optional.ofNullable(dh);
    }

    @Override
    public Optional<Signer> signer(AlgId algId) {
      return Optional.ofNullable(signer);
    }

    @Override
    public Optional<Verifier> verifier(AlgId algId) {
      return Optional.ofNullable(verifier);
    }

    @Override
    public Optional<Aead> aead(AlgId algId) {
      return Optional.ofNullable(aead);
    }

    @Override
    public Optional<Kdf> kdf(AlgId algId) {
      return Optional.ofNullable(kdf);
    }

    /** The fixed-purpose digests are not under test here: those of the standard registry. */
    @Override
    public Optional<Digest> digest(AlgId algId) {
      return STANDARD_DIGESTS.stream().filter(d -> d.algId().equals(algId)).findFirst();
    }
  }
}
