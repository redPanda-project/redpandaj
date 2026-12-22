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
import im.redpanda.crypto.Signer;
import im.redpanda.crypto.SuiteId;
import im.redpanda.crypto.Verifier;
import im.redpanda.routing.FlaschenpostV2;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;

/**
 * {@link StandardSuites}: what the standard registry ships, and how a provider that cannot serve it
 * fails.
 */
class StandardSuitesTest {

  private static final AlgId RP_MLKEM1024_X25519 = AlgId.of(0x0120);
  private static final AlgId X25519_RAW = AlgId.of(0x0181);
  private static final AlgId ED25519 = AlgId.of(0x0201);
  private static final AlgId ML_DSA_87 = AlgId.of(0x0203);
  private static final AlgId SLH_DSA_SHA2_256S = AlgId.of(0x0210);
  private static final AlgId AES_256_GCM = AlgId.of(0x0301);
  private static final AlgId CHACHA20_POLY1305 = AlgId.of(0x0302);
  private static final AlgId HKDF_SHA_256 = AlgId.of(0x0401);
  private static final AlgId HKDF_SHA_512 = AlgId.of(0x0402);
  private static final AlgId SHA_256 = AlgId.of(0x0501);
  private static final AlgId SHA_512 = AlgId.of(0x0502);

  /** FIPS 180-4 example values for the message "abc". */
  private static final String SHA_256_ABC =
      "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";

  private static final String SHA_512_ABC =
      "ddaf35a193617abacc417349ae20413112e6fa4e89a97ea20a9eeee64b55d39a"
          + "2192992a274fc1a836ba3c23a3feebbd454d4423643ce80e2a9ac94fa54ca49f";

  private final SuiteRegistry standard = TestSuites.standardRegistry();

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
    assertThat(standard.fixedPurposeDigest("nodeSeedExpansion").orElseThrow().algId())
        .isEqualTo(AlgId.of(0x0501));
    assertThat(standard.fixedPurposeDigest("sha3")).isEmpty();
    assertThat(standard.algorithmName(AlgId.of(0x0502))).contains("SHA-512 (FIPS 180-4)");
  }

  @Test
  void theProtocol23RowsAreTodaysThreeSuitesAndOneSignatureScheme() {
    LinkSuite link = standard.link(SuiteId.of(0x0100)).orElseThrow();
    OnionSuite onion = standard.onion(SuiteId.of(0x0201)).orElseThrow();
    E2eSuite e2e = standard.e2e(SuiteId.of(0x0301)).orElseThrow();

    assertThat(standard.link(SuiteId.of(0x0101)))
        .as("L-C1 (DHKEM) is a reserved id, never shipped and never reused")
        .isEmpty();
    assertThat(standard.link(SuiteId.of(0x0102))).as("L-C2 is reserved too").isEmpty();
    assertThat(List.<Suite>of(link, onion, e2e))
        .extracting(Suite::name)
        .containsExactly("L-P23", "O-C1", "E-C1");
    for (Suite suite : List.<Suite>of(link, onion, e2e)) {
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
   * SPEC-crypto-agility §2.3: the standard registry holds the protocol-23 rows and the protocol-24
   * rows L-H1, L-H2 (LINK over the hybrid KEM) and O-C2 (ONION drill suite), in that order per
   * layer, and nothing else.
   */
  @Test
  void theProtocol24RowsL_H1_L_H2_O_C2AreRegisteredAsSpecified() {
    assertThat(standard.suites())
        .extracting(suite -> suite.id() + " " + suite.name())
        .containsExactly(
            "0x0100 L-P23",
            "0x0111 L-H1",
            "0x0112 L-H2",
            "0x0201 O-C1",
            "0x0202 O-C2",
            "0x0301 E-C1");

    LinkSuite lh1 = standard.link(SuiteId.of(0x0111)).orElseThrow();
    LinkSuite lh2 = standard.link(SuiteId.of(0x0112)).orElseThrow();
    for (LinkSuite row : List.of(lh1, lh2)) {
      assertThat(row.usesKem()).as(row.name()).isTrue();
      assertThat(row.kem().algId()).as(row.name()).isEqualTo(RP_MLKEM1024_X25519);
      assertThat(row.kdf().algId()).as(row.name()).isEqualTo(HKDF_SHA_512);
      assertThat(row.kdf().hashLength()).as(row.name()).isEqualTo(64);
      assertThat(RegistryAlgorithms.sizesOf(row)).isEmpty();
    }
    assertThat(lh1.aead().algId()).isEqualTo(AES_256_GCM);
    assertThat(lh1.purpose()).contains("PREFERRED at the flag day");
    assertThat(lh2.aead().algId()).isEqualTo(CHACHA20_POLY1305);
    assertThat(lh2.purpose()).contains("ACTIVE at the flag day");
    assertThat(lh1.kem()).isSameAs(lh2.kem());
    assertThat(lh1.kem().publicKeyLength()).isEqualTo(1600);
    assertThat(lh1.kem().ciphertextLength()).isEqualTo(1600);
    assertThat(lh1.kem().privateKeyLength()).isEqualTo(32);
    assertThat(lh1.kem().sharedSecretLength()).isEqualTo(32);

    OnionSuite oc2 = standard.onion(SuiteId.of(0x0202)).orElseThrow();
    assertThat(oc2.name()).isEqualTo("O-C2");
    assertThat(oc2.keyAgreement().algId()).isEqualTo(X25519_RAW);
    assertThat(oc2.aead().algId()).isEqualTo(CHACHA20_POLY1305);
    assertThat(oc2.kdf().algId()).isEqualTo(HKDF_SHA_512);
    assertThat(oc2.cellSize()).isEqualTo(2048);
    assertThat(oc2.purpose()).isEqualTo("Drill suite, cell 2048 B");

    assertThat(standard.algorithmName(RP_MLKEM1024_X25519))
        .contains("RP-MLKEM1024-X25519 (named hybrid KEM, ML-KEM-1024 + raw X25519)");
    assertThat(standard.algorithmName(CHACHA20_POLY1305)).contains("ChaCha20-Poly1305 (RFC 8439)");
    assertThat(standard.algorithmName(HKDF_SHA_512))
        .contains("HKDF-SHA-512 (RFC 5869; SHA-512 is the suite's hash)");
    assertThat(StandardSuites.PROTOCOL_23_ROWS)
        .containsExactlyInAnyOrder(SuiteId.of(0x0100), SuiteId.of(0x0201), SuiteId.of(0x0301));
  }

  /** The hybrid KEM, ChaCha20-Poly1305 and HKDF-SHA-512 are required: a clear startup error. */
  @Test
  void aMissingProtocol24AlgorithmIsAClearStartupError() {
    StubProvider complete = complete();

    assertMissing(complete.withoutProtocol24(RP_MLKEM1024_X25519), "KEM", "0x0120");
    assertMissing(complete.withoutProtocol24(CHACHA20_POLY1305), "AEAD", "0x0302");
    assertMissing(complete.withoutProtocol24(HKDF_SHA_512), "KDF", "0x0402");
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
    for (String name : List.of("S-C", "S-H")) {
      assertThat(rebuilt.signatureSet(name).orElseThrow().members())
          .isEqualTo(standard.signatureSet(name).orElseThrow().members());
    }
    assertThat(rebuilt.anchorSet("anchor-node-v1").orElseThrow().members())
        .isEqualTo(standard.anchorSet("anchor-node-v1").orElseThrow().members());
  }

  /**
   * SPEC-crypto-agility §2.3 and §3.1 (b): the protocol-24 signature sets S-C and S-H and the one
   * node anchor set at the flag day; the protocol-23 signature scheme S-C is unchanged next to
   * them.
   */
  @Test
  void signatureSetsAndTheNodeAnchorSetAreRegistered() {
    assertThat(standard.signatureSet("S-C").orElseThrow().algIds()).containsExactly(ED25519);
    assertThat(standard.signatureSet("S-H").orElseThrow().algIds())
        .containsExactly(ED25519, ML_DSA_87);
    assertThat(standard.anchorSet("anchor-node-v1").orElseThrow().algIds())
        .containsExactly(ED25519, ML_DSA_87, SLH_DSA_SHA2_256S);
    assertThat(standard.signatureSet("anchor-node-v1")).as("an anchor set is not a set").isEmpty();
    assertThat(standard.anchorSet("S-H")).isEmpty();
    assertThat(standard.signatureSet("S-R")).isEmpty();
    assertThat(standard.signatureSets().keySet()).containsExactly("S-C", "S-H");
    assertThat(standard.anchorSets().keySet()).containsExactly("anchor-node-v1");
    assertThat(standard.algorithmName(ML_DSA_87)).contains("ML-DSA-87 (FIPS 204)");
    assertThat(standard.algorithmName(SLH_DSA_SHA2_256S)).contains("SLH-DSA-SHA2-256s (FIPS 205)");
    assertThat(standard.signature().algId()).isEqualTo(ED25519);
  }

  @Test
  void aMissingPostQuantumSignatureAdapterIsAClearStartupError() {
    StubProvider complete = complete();
    for (AlgId missing : List.of(ML_DSA_87, SLH_DSA_SHA2_256S)) {
      assertMissing(complete.without(missing, true), "SIG (signer)", missing.toString());
      assertMissing(complete.without(missing, false), "SIG (verifier)", missing.toString());
    }
  }

  @Test
  void aMissingAlgorithmIsAClearStartupError() {
    StubProvider complete = complete();

    assertMissing(
        new StubProvider(
            null,
            complete.aead,
            complete.kdf,
            complete.signer,
            complete.verifier,
            complete.sha256,
            complete.sha512),
        "DH",
        "0x0181");
    assertMissing(
        new StubProvider(
            complete.dh,
            null,
            complete.kdf,
            complete.signer,
            complete.verifier,
            complete.sha256,
            complete.sha512),
        "AEAD",
        "0x0301");
    assertMissing(
        new StubProvider(
            complete.dh,
            complete.aead,
            null,
            complete.signer,
            complete.verifier,
            complete.sha256,
            complete.sha512),
        "KDF",
        "0x0401");
    assertMissing(
        new StubProvider(
            complete.dh,
            complete.aead,
            complete.kdf,
            null,
            complete.verifier,
            complete.sha256,
            complete.sha512),
        "SIG (signer)",
        "0x0201");
    assertMissing(
        new StubProvider(
            complete.dh,
            complete.aead,
            complete.kdf,
            complete.signer,
            null,
            complete.sha256,
            complete.sha512),
        "SIG (verifier)",
        "0x0201");
  }

  @Test
  void aProviderThatAnswersWithAnotherAlgorithmIsRejected() {
    StubProvider complete = complete();
    StubProvider lying =
        new StubProvider(
            complete.dh,
            complete.aead,
            TestSuites.FAKE_KDF,
            complete.signer,
            complete.verifier,
            complete.sha256,
            complete.sha512);

    assertThatThrownBy(() -> StandardSuites.registry(lying))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("0x0401")
        .hasMessageContaining("0xFF41")
        .hasMessageContaining(StubProvider.class.getName());
  }

  @Test
  void fixedPurposesHashWithTheRightFunction() {
    byte[] abc = "abc".getBytes(StandardCharsets.US_ASCII);

    for (String purpose :
        List.of("fingerprint", "proofOfWork", "negativeCache", "nodeSeedExpansion")) {
      Digest digest = standard.fixedPurposeDigest(purpose).orElseThrow();
      assertThat(digest.algId()).as(purpose).isEqualTo(SHA_256);
      assertThat(digest.length()).as(purpose).isEqualTo(32);
      assertThat(HexFormat.of().formatHex(digest.hash(abc))).as(purpose).isEqualTo(SHA_256_ABC);
    }
    Digest update = standard.fixedPurposeDigest("updateDigest").orElseThrow();
    assertThat(update.algId()).isEqualTo(SHA_512);
    assertThat(update.length()).isEqualTo(64);
    assertThat(HexFormat.of().formatHex(update.hash(abc))).isEqualTo(SHA_512_ABC);

    assertThat(standard.fixedPurposeDigest("unknownPurpose")).isEmpty();
    assertThat(standard.fixedPurposeDigest("")).isEmpty();
  }

  @Test
  void aMissingDigestIsAClearStartupError() {
    StubProvider complete = complete();

    assertMissing(
        new StubProvider(
            complete.dh,
            complete.aead,
            complete.kdf,
            complete.signer,
            complete.verifier,
            null,
            complete.sha512),
        "HASH",
        "0x0501");
    assertMissing(
        new StubProvider(
            complete.dh,
            complete.aead,
            complete.kdf,
            complete.signer,
            complete.verifier,
            complete.sha256,
            null),
        "HASH",
        "0x0502");
  }

  @Test
  void aProviderThatAnswersADigestLookupWithAnotherAlgorithmIsRejected() {
    StubProvider complete = complete();
    StubProvider swapped =
        new StubProvider(
            complete.dh,
            complete.aead,
            complete.kdf,
            complete.signer,
            complete.verifier,
            complete.sha512,
            complete.sha256);

    assertThatThrownBy(() -> StandardSuites.registry(swapped))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("HASH lookup for algorithm 0x0501")
        .hasMessageContaining("with an implementation of 0x0502")
        .hasMessageContaining(StubProvider.class.getName());

    StubProvider sha256Twice =
        new StubProvider(
            complete.dh,
            complete.aead,
            complete.kdf,
            complete.signer,
            complete.verifier,
            complete.sha256,
            complete.sha256);

    assertThatThrownBy(() -> StandardSuites.registry(sha256Twice))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("HASH lookup for algorithm 0x0502")
        .hasMessageContaining("with an implementation of 0x0501");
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
        link.keyAgreement(),
        link.aead(),
        link.kdf(),
        signature.signer(),
        signature.verifier(),
        standard.fixedPurposeDigest("fingerprint").orElseThrow(),
        standard.fixedPurposeDigest("updateDigest").orElseThrow());
  }

  /**
   * Answers every lookup of a role with the one port it was given, or with nothing; digests are
   * answered by the requested id, {@code sha256} for 0x0501 and {@code sha512} for 0x0502. Signer
   * and verifier lookups for 0x0201 get {@code signer} / {@code verifier}; other signature ids are
   * answered from {@code otherSigners} / {@code otherVerifiers} (by default the post-quantum ports
   * of the standard registry). AEAD 0x0301 and KDF 0x0401 get {@code aead} / {@code kdf}; KEM
   * lookups and other AEAD and KDF ids are answered from {@code protocol24} (by default the hybrid
   * KEM, ChaCha20-Poly1305 and HKDF-SHA-512 of the standard registry).
   */
  private record StubProvider(
      DiffieHellman dh,
      Aead aead,
      Kdf kdf,
      Signer signer,
      Verifier verifier,
      Digest sha256,
      Digest sha512,
      Map<AlgId, Signer> otherSigners,
      Map<AlgId, Verifier> otherVerifiers,
      Map<AlgId, Object> protocol24)
      implements AlgorithmProvider {

    StubProvider(
        DiffieHellman dh,
        Aead aead,
        Kdf kdf,
        Signer signer,
        Verifier verifier,
        Digest sha256,
        Digest sha512) {
      this(
          dh,
          aead,
          kdf,
          signer,
          verifier,
          sha256,
          sha512,
          pqSigners(),
          pqVerifiers(),
          protocol24Ports());
    }

    /** This provider without one of the protocol-24 suite algorithms (KEM, AEAD or KDF). */
    StubProvider withoutProtocol24(AlgId algId) {
      Map<AlgId, Object> ports = new HashMap<>(protocol24);
      ports.remove(algId);
      return new StubProvider(
          dh, aead, kdf, signer, verifier, sha256, sha512, otherSigners, otherVerifiers, ports);
    }

    /** The KEM, AEAD and KDF ports of the protocol-24 rows, from L-H2 of the standard registry. */
    private static Map<AlgId, Object> protocol24Ports() {
      LinkSuite lh2 = TestSuites.standardRegistry().link(StandardSuites.L_H2).orElseThrow();
      Map<AlgId, Object> ports = new HashMap<>();
      ports.put(lh2.kem().algId(), lh2.kem());
      ports.put(lh2.aead().algId(), lh2.aead());
      ports.put(lh2.kdf().algId(), lh2.kdf());
      return ports;
    }

    private <T> Optional<T> protocol24(AlgId algId, Class<T> role) {
      return Optional.ofNullable(protocol24.get(algId)).filter(role::isInstance).map(role::cast);
    }

    /** This provider without the signer (or the verifier) of one algorithm other than 0x0201. */
    StubProvider without(AlgId algId, boolean signerHalf) {
      Map<AlgId, Signer> signers = new HashMap<>(otherSigners);
      Map<AlgId, Verifier> verifiers = new HashMap<>(otherVerifiers);
      if (signerHalf) {
        signers.remove(algId);
      } else {
        verifiers.remove(algId);
      }
      return new StubProvider(
          dh, aead, kdf, signer, verifier, sha256, sha512, signers, verifiers, protocol24);
    }

    private static Map<AlgId, Signer> pqSigners() {
      Map<AlgId, Signer> signers = new HashMap<>();
      anchorMembers().forEach(member -> signers.put(member.algId(), member.signer()));
      signers.remove(ED25519);
      return signers;
    }

    private static Map<AlgId, Verifier> pqVerifiers() {
      Map<AlgId, Verifier> verifiers = new HashMap<>();
      anchorMembers().forEach(member -> verifiers.put(member.algId(), member.verifier()));
      verifiers.remove(ED25519);
      return verifiers;
    }

    private static List<SignatureSet.Member> anchorMembers() {
      return TestSuites.standardRegistry().anchorSet("anchor-node-v1").orElseThrow().members();
    }

    @Override
    public Optional<Kem> kem(AlgId algId) {
      return protocol24(algId, Kem.class);
    }

    @Override
    public Optional<DiffieHellman> diffieHellman(AlgId algId) {
      return Optional.ofNullable(dh);
    }

    @Override
    public Optional<Signer> signer(AlgId algId) {
      return Optional.ofNullable(algId.equals(ED25519) ? signer : otherSigners.get(algId));
    }

    @Override
    public Optional<Verifier> verifier(AlgId algId) {
      return Optional.ofNullable(algId.equals(ED25519) ? verifier : otherVerifiers.get(algId));
    }

    @Override
    public Optional<Aead> aead(AlgId algId) {
      return algId.equals(AES_256_GCM) ? Optional.ofNullable(aead) : protocol24(algId, Aead.class);
    }

    @Override
    public Optional<Kdf> kdf(AlgId algId) {
      return algId.equals(HKDF_SHA_256) ? Optional.ofNullable(kdf) : protocol24(algId, Kdf.class);
    }

    @Override
    public Optional<Digest> digest(AlgId algId) {
      if (algId.equals(SHA_256)) {
        return Optional.ofNullable(sha256);
      }
      if (algId.equals(SHA_512)) {
        return Optional.ofNullable(sha512);
      }
      return Optional.empty();
    }
  }
}
