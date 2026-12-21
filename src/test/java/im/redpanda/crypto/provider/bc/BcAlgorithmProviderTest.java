package im.redpanda.crypto.provider.bc;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.AlgorithmProvider;
import im.redpanda.crypto.suite.LinkSuite;
import im.redpanda.crypto.suite.OnionSuite;
import im.redpanda.crypto.suite.Suite;
import im.redpanda.crypto.suite.TestSuites;
import java.security.Provider;
import java.security.Security;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.stream.IntStream;
import javax.crypto.Cipher;
import org.junit.jupiter.api.Test;

/** {@link BcAlgorithmProvider}, its {@link ServiceLoader} registration, provider registration. */
class BcAlgorithmProviderTest {

  private static final AlgId X25519_DHKEM = AlgId.of(0x0101);
  private static final AlgId ML_KEM_1024 = AlgId.of(0x0103);
  private static final AlgId ML_KEM_1024_X25519 = AlgId.of(0x0120);
  private static final AlgId X25519 = AlgId.of(0x0181);
  private static final AlgId ED25519 = AlgId.of(0x0201);
  private static final AlgId ML_DSA_87 = AlgId.of(0x0203);
  private static final AlgId SLH_DSA_SHA2_256S = AlgId.of(0x0210);
  private static final AlgId AES_256_GCM = AlgId.of(0x0301);
  private static final AlgId CHACHA20_POLY1305 = AlgId.of(0x0302);
  private static final AlgId HKDF_SHA_256 = AlgId.of(0x0401);
  private static final AlgId HKDF_SHA_512 = AlgId.of(0x0402);
  private static final AlgId SHA_256 = AlgId.of(0x0501);
  private static final AlgId SHA_512 = AlgId.of(0x0502);

  private final AlgorithmProvider provider = new BcAlgorithmProvider();

  @Test
  void isTheOneProviderTheServiceLoaderFinds() {
    List<AlgorithmProvider> found =
        ServiceLoader.load(AlgorithmProvider.class).stream()
            .map(ServiceLoader.Provider::get)
            .toList();

    assertThat(found).hasSize(1);
    assertThat(found.get(0)).isInstanceOf(BcAlgorithmProvider.class);
  }

  @Test
  void handsOutEachAlgorithmInItsRoleOnly() {
    assertThat(provider.diffieHellman(X25519)).containsInstanceOf(BcX25519.class);
    assertThat(provider.kem(ML_KEM_1024)).containsInstanceOf(BcMlKem1024.class);
    assertThat(provider.kem(ML_KEM_1024_X25519)).containsInstanceOf(BcMlKem1024X25519.class);
    assertThat(provider.signer(ED25519)).containsInstanceOf(BcEd25519.class);
    assertThat(provider.verifier(ED25519)).containsInstanceOf(BcEd25519.class);
    assertThat(provider.signer(ML_DSA_87)).containsInstanceOf(BcMlDsa87.class);
    assertThat(provider.verifier(ML_DSA_87)).containsInstanceOf(BcMlDsa87.class);
    assertThat(provider.signer(SLH_DSA_SHA2_256S)).containsInstanceOf(BcSlhDsaSha2256s.class);
    assertThat(provider.verifier(SLH_DSA_SHA2_256S)).containsInstanceOf(BcSlhDsaSha2256s.class);
    assertThat(provider.aead(AES_256_GCM)).containsInstanceOf(BcAes256Gcm.class);
    assertThat(provider.kdf(HKDF_SHA_256)).containsInstanceOf(BcHkdfSha256.class);
    assertThat(provider.aead(CHACHA20_POLY1305)).containsInstanceOf(BcChaCha20Poly1305.class);
    assertThat(provider.kdf(HKDF_SHA_512)).containsInstanceOf(BcHkdfSha512.class);
    assertThat(provider.digest(SHA_256)).containsInstanceOf(BcSha256.class);
    assertThat(provider.digest(SHA_512)).containsInstanceOf(BcSha512.class);

    List<AlgId> kems = List.of(ML_KEM_1024, ML_KEM_1024_X25519);
    List<AlgId> signatures = List.of(ED25519, ML_DSA_87, SLH_DSA_SHA2_256S);
    List<AlgId> aeads = List.of(AES_256_GCM, CHACHA20_POLY1305);
    List<AlgId> kdfs = List.of(HKDF_SHA_256, HKDF_SHA_512);
    List<AlgId> digests = List.of(SHA_256, SHA_512);
    for (AlgId algId :
        new AlgId[] {
          X25519,
          ML_KEM_1024,
          ML_KEM_1024_X25519,
          ED25519,
          ML_DSA_87,
          SLH_DSA_SHA2_256S,
          AES_256_GCM,
          CHACHA20_POLY1305,
          HKDF_SHA_256,
          HKDF_SHA_512,
          SHA_256,
          SHA_512
        }) {
      assertThat(provider.kem(algId).isPresent()).isEqualTo(kems.contains(algId));
      assertThat(provider.diffieHellman(algId).isPresent()).isEqualTo(algId.equals(X25519));
      assertThat(provider.signer(algId).isPresent()).isEqualTo(signatures.contains(algId));
      assertThat(provider.verifier(algId).isPresent()).isEqualTo(signatures.contains(algId));
      assertThat(provider.aead(algId).isPresent()).isEqualTo(aeads.contains(algId));
      assertThat(provider.kdf(algId).isPresent()).isEqualTo(kdfs.contains(algId));
      assertThat(provider.digest(algId).isPresent()).isEqualTo(digests.contains(algId));
    }
  }

  @Test
  void everyPortReportsTheAlgIdItWasLookedUpWith() {
    assertThat(provider.diffieHellman(X25519).orElseThrow().algId()).isEqualTo(X25519);
    assertThat(provider.kem(ML_KEM_1024).orElseThrow().algId()).isEqualTo(ML_KEM_1024);
    assertThat(provider.kem(ML_KEM_1024_X25519).orElseThrow().algId())
        .isEqualTo(ML_KEM_1024_X25519);
    assertThat(provider.signer(ED25519).orElseThrow().algId()).isEqualTo(ED25519);
    assertThat(provider.verifier(ED25519).orElseThrow().algId()).isEqualTo(ED25519);
    assertThat(provider.signer(ML_DSA_87).orElseThrow().algId()).isEqualTo(ML_DSA_87);
    assertThat(provider.verifier(ML_DSA_87).orElseThrow().algId()).isEqualTo(ML_DSA_87);
    assertThat(provider.signer(SLH_DSA_SHA2_256S).orElseThrow().algId())
        .isEqualTo(SLH_DSA_SHA2_256S);
    assertThat(provider.verifier(SLH_DSA_SHA2_256S).orElseThrow().algId())
        .isEqualTo(SLH_DSA_SHA2_256S);
    assertThat(provider.aead(AES_256_GCM).orElseThrow().algId()).isEqualTo(AES_256_GCM);
    assertThat(provider.kdf(HKDF_SHA_256).orElseThrow().algId()).isEqualTo(HKDF_SHA_256);
    assertThat(provider.aead(CHACHA20_POLY1305).orElseThrow().algId()).isEqualTo(CHACHA20_POLY1305);
    assertThat(provider.kdf(HKDF_SHA_512).orElseThrow().algId()).isEqualTo(HKDF_SHA_512);
    assertThat(provider.digest(SHA_256).orElseThrow().algId()).isEqualTo(SHA_256);
    assertThat(provider.digest(SHA_512).orElseThrow().algId()).isEqualTo(SHA_512);
  }

  /**
   * The provider does not offer DHKEM yet nor a signature id the registry does not define (0x0202,
   * 0x0211); raw X25519 is not a KEM, ML-KEM-1024 and RP-MLKEM1024-X25519 are no Diffie-Hellman,
   * the signature algorithms are no KEM. ChaCha20-Poly1305, HKDF-SHA-512, ML-KEM-1024,
   * RP-MLKEM1024-X25519, ML-DSA-87 and SLH-DSA-SHA2-256s are offered (above) although no suite row
   * uses them yet.
   */
  @Test
  void doesNotKnowWhatItDoesNotShip() {
    assertThat(provider.kem(X25519_DHKEM)).isEmpty();
    assertThat(provider.kem(X25519)).isEmpty();
    assertThat(provider.diffieHellman(X25519_DHKEM)).isEmpty();
    assertThat(provider.diffieHellman(ML_KEM_1024)).isEmpty();
    assertThat(provider.diffieHellman(ML_KEM_1024_X25519)).isEmpty();
    assertThat(provider.kem(AlgId.of(0x0121))).isEmpty();
    assertThat(provider.signer(AlgId.of(0x0202))).isEmpty();
    assertThat(provider.verifier(AlgId.of(0x0202))).isEmpty();
    assertThat(provider.signer(AlgId.of(0x0211))).isEmpty();
    assertThat(provider.kem(ML_DSA_87)).isEmpty();
    assertThat(provider.kem(SLH_DSA_SHA2_256S)).isEmpty();
    assertThat(provider.aead(AlgId.of(0x0303))).isEmpty();
    assertThat(provider.kdf(AlgId.of(0x0403))).isEmpty();
    assertThat(provider.digest(AlgId.of(0x0503))).isEmpty();
  }

  /**
   * The protocol-24 rows of the standard registry (L-H1, L-H2, O-C2) are served by this provider:
   * the hybrid KEM, ChaCha20-Poly1305 and HKDF-SHA-512 adapters, the same instances it hands out.
   */
  @Test
  void servesTheProtocol24RowsOfTheStandardRegistry() {
    Map<String, Suite> rows = new HashMap<>();
    TestSuites.standardRegistry().suites().forEach(suite -> rows.put(suite.name(), suite));
    LinkSuite lh1 = (LinkSuite) rows.get("L-H1");
    LinkSuite lh2 = (LinkSuite) rows.get("L-H2");
    OnionSuite oc2 = (OnionSuite) rows.get("O-C2");

    assertThat(lh1.kem()).isSameAs(provider.kem(ML_KEM_1024_X25519).orElseThrow());
    assertThat(lh2.kem()).isSameAs(lh1.kem());
    assertThat(lh1.aead()).isSameAs(provider.aead(AES_256_GCM).orElseThrow());
    assertThat(lh2.aead()).isSameAs(provider.aead(CHACHA20_POLY1305).orElseThrow());
    assertThat(oc2.aead()).isSameAs(provider.aead(CHACHA20_POLY1305).orElseThrow());
    for (Suite row : List.<Suite>of(lh1, lh2)) {
      assertThat(((LinkSuite) row).kdf()).isSameAs(provider.kdf(HKDF_SHA_512).orElseThrow());
    }
    assertThat(oc2.kdf()).isSameAs(provider.kdf(HKDF_SHA_512).orElseThrow());
    assertThat(oc2.keyAgreement()).isSameAs(provider.diffieHellman(X25519).orElseThrow());
  }

  @Test
  void returnsTheSameStatelessInstanceOnEveryLookup() {
    assertThat(provider.aead(AES_256_GCM).orElseThrow())
        .isSameAs(provider.aead(AES_256_GCM).orElseThrow())
        .isSameAs(new BcAlgorithmProvider().aead(AES_256_GCM).orElseThrow());
    assertThat(provider.signer(ED25519).orElseThrow())
        .isSameAs(provider.verifier(ED25519).orElseThrow());
    assertThat(provider.signer(ML_DSA_87).orElseThrow())
        .isSameAs(provider.verifier(ML_DSA_87).orElseThrow())
        .isSameAs(new BcAlgorithmProvider().signer(ML_DSA_87).orElseThrow());
    assertThat(provider.signer(SLH_DSA_SHA2_256S).orElseThrow())
        .isSameAs(provider.verifier(SLH_DSA_SHA2_256S).orElseThrow());
  }

  /**
   * Registration is idempotent, also under concurrency, and appends: the provider must not move in
   * front of the JDK providers, or {@code Cipher.getInstance("AES/GCM/NoPadding")} would change its
   * implementation.
   */
  @Test
  void providerRegistrationIsIdempotentAndKeepsTheJdkFirst() throws Exception {
    IntStream.range(0, 32).parallel().forEach(i -> BcProviderRegistration.ensureRegistered());
    BcProviderRegistration.ensureRegistered();

    Provider[] providers = Security.getProviders();
    assertThat(providers).filteredOn(p -> p.getName().equals("BC")).hasSize(1);
    assertThat(providers[0].getName()).isNotEqualTo("BC");
    assertThat(Cipher.getInstance("AES/GCM/NoPadding").getProvider().getName()).isNotEqualTo("BC");
  }
}
