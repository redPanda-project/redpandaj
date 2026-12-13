package im.redpanda.crypto;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.crypto.suite.LinkSuite;
import im.redpanda.crypto.suite.OnionSuite;
import im.redpanda.crypto.suite.Protocol23Suites;
import im.redpanda.crypto.suite.SignatureScheme;
import im.redpanda.crypto.suite.SuiteConformance;
import im.redpanda.crypto.suite.TestSuites;
import org.junit.jupiter.api.Test;

/**
 * Compiles against {@code crypto.suite} from another package, the way the transport and routing
 * tests of the later steps do: everything they need must be public, and nothing more is needed —
 * {@code StandardSuites} and {@code SuiteRegistry.Builder.allowTestOnlySuites()} are
 * package-private (SPEC-crypto-agility §8.2), so this file would not compile if it tried to use
 * them.
 */
class PublicSuiteApiTest {

  @Test
  void protocolCodeGetsItsSuitesAndReadsEveryLengthFromThem() {
    LinkSuite link = Protocol23Suites.link();
    OnionSuite onion = Protocol23Suites.onion();
    SignatureScheme signature = Protocol23Suites.signature();

    assertThat(link.keyAgreement().publicKeyLength()).isPositive();
    assertThat(link.aead().keyLength()).isPositive();
    assertThat(link.kdf().hashLength()).isPositive();
    assertThat(onion.cellSize()).isPositive();
    assertThat(signature.signer().algId()).isEqualTo(signature.verifier().algId());
  }

  @Test
  void aTestOfAnotherPackageGetsTheFakeSuiteObjectsFromTestSuites() throws Exception {
    LinkSuite fakeLink = TestSuites.fakeLink();
    OnionSuite fakeOnion = TestSuites.fakeOnion();

    assertThat(fakeLink.id()).isEqualTo(TestSuites.FAKE_SUITE_ID);
    assertThat(fakeOnion.id()).isEqualTo(TestSuites.FAKE_SUITE_ID);
    assertThat(TestSuites.registry().link(TestSuites.FAKE_SUITE_ID)).contains(fakeLink);
    assertThat(TestSuites.registry().onion(TestSuites.FAKE_SUITE_ID)).contains(fakeOnion);
    assertThat(fakeOnion.cellSize())
        .isEqualTo(TestSuites.FAKE_CELL_SIZE)
        .isNotEqualTo(Protocol23Suites.onion().cellSize());
    assertThat(fakeLink.keyAgreement().sharedSecretLength())
        .isNotEqualTo(Protocol23Suites.link().keyAgreement().sharedSecretLength());
    SuiteConformance.link(fakeLink);
    SuiteConformance.onion(fakeOnion);
  }
}
