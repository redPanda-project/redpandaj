package im.redpanda.crypto.suite;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.DiffieHellman;
import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.Layer;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.PublicKey;
import java.security.InvalidKeyException;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;

/**
 * SPEC-crypto-agility §8.2 and first acceptance criterion: the conformance run covers <b>every</b>
 * registry row — the standard rows and the fake suite {@code 0xFF01}, which only {@link TestSuites}
 * registers.
 */
class SuiteConformanceTest {

  @TestFactory
  Stream<DynamicTest> everyRowOfTheRegistryIncludingTheFakeSuite() {
    return SuiteConformance.tests(TestSuites.registry());
  }

  /** Guards the factory above against silently running over fewer rows than the registry has. */
  @Test
  void theRunCoversTheStandardRowsAndTheFakeSuiteInEveryLayerAndTheSignatureScheme() {
    List<String> names =
        SuiteConformance.tests(TestSuites.registry()).map(DynamicTest::getDisplayName).toList();

    assertThat(names)
        .containsExactly(
            "LINK 0x0100 L-P23",
            "LINK 0xFF01 L-FAKE",
            "ONION 0x0201 O-C1",
            "ONION 0xFF01 O-FAKE",
            "E2E 0x0301 E-C1",
            "E2E 0xFF01 E-FAKE",
            "SIG 0x0201 S-C");
    for (Layer layer : Layer.values()) {
      assertThat(TestSuites.registry().shipped(layer))
          .hasSize(TestSuites.standardRegistry().shipped(layer).size() + 1)
          .contains(TestSuites.FAKE_SUITE_ID);
    }
    assertThat(names).hasSize(TestSuites.registry().suites().size() + 1);
  }

  /** The fake suite really is different: a run that hard-coded today's lengths would not pass. */
  @Test
  void theFakeSuiteSharesNoAlgorithmAndNoLengthWithTheStandardSuites() {
    LinkSuite standard = Protocol23Suites.link();
    LinkSuite fake = TestSuites.fakeLink();

    assertThat(fake.keyAgreement().algId()).isNotEqualTo(standard.keyAgreement().algId());
    assertThat(fake.aead().algId()).isNotEqualTo(standard.aead().algId());
    assertThat(fake.kdf().algId()).isNotEqualTo(standard.kdf().algId());
    assertThat(fake.keyAgreement().publicKeyLength())
        .isNotEqualTo(standard.keyAgreement().publicKeyLength());
    assertThat(fake.keyAgreement().privateKeyLength())
        .isNotEqualTo(standard.keyAgreement().privateKeyLength());
    assertThat(fake.keyAgreement().seedLength()).isNotEqualTo(standard.keyAgreement().seedLength());
    assertThat(fake.keyAgreement().sharedSecretLength())
        .isNotEqualTo(standard.keyAgreement().sharedSecretLength());
    assertThat(fake.aead().keyLength()).isNotEqualTo(standard.aead().keyLength());
    assertThat(fake.aead().nonceLength()).isNotEqualTo(standard.aead().nonceLength());
    assertThat(fake.aead().tagLength()).isNotEqualTo(standard.aead().tagLength());
    assertThat(fake.kdf().hashLength()).isNotEqualTo(standard.kdf().hashLength());
    assertThat(TestSuites.fakeOnion().cellSize()).isNotEqualTo(Protocol23Suites.onion().cellSize());
  }

  /** Self-check: the conformance run is able to fail. */
  @Test
  void aSuiteWhoseKeyAgreementDoesNotAgreeFailsTheRun() {
    DiffieHellman broken = new DisagreeingDiffieHellman(TestSuites.FAKE_DH);
    LinkSuite link =
        new LinkSuite(
            TestSuites.FAKE_SUITE_ID,
            "L-BROKEN",
            broken,
            TestSuites.FAKE_AEAD,
            TestSuites.FAKE_KDF,
            "broken");
    OnionSuite onion =
        new OnionSuite(
            TestSuites.FAKE_SUITE_ID,
            "O-BROKEN",
            broken,
            TestSuites.FAKE_AEAD,
            TestSuites.FAKE_KDF,
            TestSuites.FAKE_CELL_SIZE,
            "broken");
    E2eSuite e2e =
        new E2eSuite(
            TestSuites.FAKE_SUITE_ID,
            "E-BROKEN",
            broken,
            TestSuites.FAKE_AEAD,
            TestSuites.FAKE_KDF,
            "broken");

    for (Suite suite : List.of(link, onion, e2e)) {
      assertThatThrownBy(() -> SuiteConformance.check(suite))
          .as(suite.name())
          .isInstanceOfAny(AssertionError.class, java.security.GeneralSecurityException.class);
    }
  }

  /** Returns each side's own private key as the "shared" secret, so the two sides never agree. */
  private record DisagreeingDiffieHellman(DiffieHellman delegate) implements DiffieHellman {

    @Override
    public AlgId algId() {
      return delegate.algId();
    }

    @Override
    public int publicKeyLength() {
      return delegate.publicKeyLength();
    }

    @Override
    public int privateKeyLength() {
      return delegate.privateKeyLength();
    }

    @Override
    public int seedLength() {
      return delegate.seedLength();
    }

    @Override
    public int sharedSecretLength() {
      return delegate.sharedSecretLength();
    }

    @Override
    public KeyPair generateKeyPair() {
      return delegate.generateKeyPair();
    }

    @Override
    public KeyPair deriveKeyPair(byte[] seed, byte[] label) {
      return delegate.deriveKeyPair(seed, label);
    }

    @Override
    public KeyPair keyPairFromPrivate(byte[] encodedPrivateKey) throws InvalidKeyException {
      return delegate.keyPairFromPrivate(encodedPrivateKey);
    }

    @Override
    public PublicKey publicKey(byte[] encoded) throws InvalidKeyException {
      return delegate.publicKey(encoded);
    }

    @Override
    public byte[] agree(PrivateKey privateKey, PublicKey peerPublicKey) {
      return Arrays.copyOf(privateKey.bytes(), sharedSecretLength());
    }
  }
}
