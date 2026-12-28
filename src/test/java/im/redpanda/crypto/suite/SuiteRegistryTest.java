package im.redpanda.crypto.suite;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.Digest;
import im.redpanda.crypto.Layer;
import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.SuiteId;
import im.redpanda.crypto.Verifier;
import java.security.InvalidKeyException;
import org.junit.jupiter.api.Test;

/** {@link SuiteRegistry}: lookups, unknown ids, the test-only range, builder checks. */
class SuiteRegistryTest {

  private static final SuiteId L_P23 = SuiteId.of(0x0100);
  private static final SuiteId O_C1 = SuiteId.of(0x0201);
  private static final SuiteId E_C1 = SuiteId.of(0x0301);

  private final SuiteRegistry standard = TestSuites.standardRegistry();

  @Test
  void aLookupFindsARowOnlyInItsOwnLayer() {
    assertThat(standard.link(L_P23)).map(LinkSuite::name).contains("L-P23");
    assertThat(standard.onion(O_C1)).map(OnionSuite::name).contains("O-C1");
    assertThat(standard.e2e(E_C1)).map(E2eSuite::name).contains("E-C1");

    assertThat(standard.link(O_C1)).isEmpty();
    assertThat(standard.onion(E_C1)).isEmpty();
    assertThat(standard.e2e(L_P23)).isEmpty();
  }

  @Test
  void anUnknownIdIsEmptyNotAnException() {
    for (int unknown : new int[] {0x0000, 0x0101, 0x0102, 0x0121, 0x0401, 0xFF01, 0xFFFF}) {
      SuiteId id = SuiteId.of(unknown);
      assertThat(standard.link(id)).as("link %s", id).isEmpty();
      assertThat(standard.onion(id)).as("onion %s", id).isEmpty();
      assertThat(standard.e2e(id)).as("e2e %s", id).isEmpty();
    }
  }

  @Test
  void shippedListsTheIdsOfALayerInRegistryOrder() {
    assertThat(standard.shipped(Layer.LINK))
        .containsExactly(L_P23, StandardSuites.L_H1, StandardSuites.L_H2);
    assertThat(standard.shipped(Layer.ONION)).containsExactly(O_C1, StandardSuites.O_C2);
    assertThat(standard.shipped(Layer.E2E)).containsExactly(E_C1);

    assertThat(TestSuites.registry().shipped(Layer.LINK))
        .containsExactly(L_P23, StandardSuites.L_H1, StandardSuites.L_H2, TestSuites.FAKE_SUITE_ID);
    assertThatThrownBy(() -> standard.shipped(Layer.LINK).add(O_C1))
        .isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(() -> standard.suites().clear())
        .isInstanceOf(UnsupportedOperationException.class);
  }

  @Test
  void aRegistryWithAdditionalRowsIsBuiltByTestWiringAlone() {
    SuiteRegistry extended = TestSuites.registry();

    assertThat(extended.link(TestSuites.FAKE_SUITE_ID)).contains(TestSuites.fakeLink());
    assertThat(extended.onion(TestSuites.FAKE_SUITE_ID)).contains(TestSuites.fakeOnion());
    assertThat(extended.e2e(TestSuites.FAKE_SUITE_ID)).contains(TestSuites.fakeE2e());
    assertThat(extended.link(L_P23)).isEqualTo(standard.link(L_P23));
    assertThat(extended.signature()).isEqualTo(standard.signature());
    assertThat(extended.algorithmName(FakeAead.ALG_ID)).contains("Fake AEAD (test-only)");
    assertThat(standard.link(TestSuites.FAKE_SUITE_ID))
        .as("the registry it was built from is untouched")
        .isEmpty();
  }

  @Test
  void aTestOnlySuiteIdIsRejectedUnlessTheBuilderWasOpenedForIt() {
    for (int testOnly : new int[] {0xFF00, 0xFF01, 0xFFFF}) {
      LinkSuite suite = fake(testOnly);
      assertThat(suite.id().isTestOnly()).isTrue();

      assertThatThrownBy(() -> fakeAlgorithms().from(standard).link(suite).build())
          .as("0x%04X", testOnly)
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining(suite.id().toString())
          .hasMessageContaining("test-only");
      assertThat(
              fakeAlgorithms()
                  .from(standard)
                  .link(suite)
                  .allowTestOnlySuites()
                  .build()
                  .link(suite.id()))
          .contains(suite);
    }
  }

  @Test
  void theSameTestOnlyIdMayExistOncePerLayerButNotTwiceInOne() {
    SuiteRegistry.Builder builder =
        fakeAlgorithms().from(standard).allowTestOnlySuites().link(TestSuites.fakeLink());
    builder.onion(TestSuites.fakeOnion()).e2e(TestSuites.fakeE2e());

    assertThatThrownBy(() -> builder.link(TestSuites.fakeLink()))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("0xFF01")
        .hasMessageContaining("LINK");
  }

  /**
   * J2-8: the algorithm table shows one row per (id, role), so two port instances of the same
   * algorithm must agree on every length. Here the fake DH wrapped twice: same id {@code 0xFF81},
   * every length one byte larger.
   */
  @Test
  void twoPortsOfOneAlgorithmWithDifferentLengthsFailTheBuild() {
    FakeDiffieHellman wrappedTwice = new FakeDiffieHellman(TestSuites.FAKE_DH);
    LinkSuite fake = TestSuites.fakeLink();
    SuiteRegistry.Builder builder =
        fakeAlgorithms()
            .from(standard)
            .allowTestOnlySuites()
            .link(fake)
            .link(
                new LinkSuite(
                    SuiteId.of(0xFF02),
                    "L-FAKE2",
                    wrappedTwice,
                    fake.aead(),
                    fake.kdf(),
                    "same DH id, other lengths"));

    assertThat(wrappedTwice.algId()).isEqualTo(TestSuites.FAKE_DH.algId());
    assertThatThrownBy(builder::build)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("algorithm 0xFF81 in role DH")
        .hasMessageContaining("different lengths");
  }

  @Test
  void aSuiteIdMustBelongToTheLayerOfItsType() {
    LinkSuite link = TestSuites.fakeLink();

    assertThatThrownBy(
            () ->
                new LinkSuite(
                    O_C1, "L-X", link.keyAgreement(), link.aead(), link.kdf(), "wrong layer"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("0x0201")
        .hasMessageContaining("LINK");
    assertThatThrownBy(
            () ->
                new OnionSuite(
                    L_P23, "O-X", link.keyAgreement(), link.aead(), link.kdf(), 512, "wrong layer"))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(
            () ->
                new E2eSuite(
                    L_P23, "E-X", link.keyAgreement(), link.aead(), link.kdf(), "wrong layer"))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(
            () ->
                new OnionSuite(
                    O_C1, "O-X", link.keyAgreement(), link.aead(), link.kdf(), 0, "no cell"))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void buildNeedsASignatureSchemeAndANameForEveryAlgorithm() {
    assertThatThrownBy(() -> SuiteRegistry.builder().build())
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("signature");
    assertThatThrownBy(
            () ->
                SuiteRegistry.builder()
                    .from(standard)
                    .allowTestOnlySuites()
                    .link(TestSuites.fakeLink())
                    .build())
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("has no name");
    assertThatThrownBy(() -> fakeAlgorithms().algorithm(FakeAead.ALG_ID, "another name"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("0xFF31");
  }

  @Test
  void algorithmNamesAreKnownForUsedAlgorithmsOnly() {
    assertThat(standard.algorithmName(standard.signature().algId())).isPresent();
    assertThat(standard.algorithmName(Protocol23Suites.link().aead().algId())).isPresent();
    assertThat(standard.algorithmName(AlgId.of(0x0101))).isEmpty();
  }

  @Test
  void theSignatureSchemeRefusesHalvesOfDifferentAlgorithmsOrLengths() {
    SignatureScheme scheme = standard.signature();
    assertThat(scheme.algId()).isEqualTo(scheme.verifier().algId());

    Verifier otherAlgorithm =
        new Verifier() {
          @Override
          public AlgId algId() {
            return AlgId.of(0xFF21);
          }

          @Override
          public int publicKeyLength() {
            return scheme.verifier().publicKeyLength();
          }

          @Override
          public int signatureLength() {
            return scheme.verifier().signatureLength();
          }

          @Override
          public PublicKey publicKey(byte[] encoded) {
            return new PublicKey(algId(), encoded);
          }

          @Override
          public boolean verify(PublicKey publicKey, byte[] message, byte[] signature) {
            return false;
          }
        };
    assertThatThrownBy(() -> new SignatureScheme("S-X", scheme.signer(), otherAlgorithm, "x"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("0x0201")
        .hasMessageContaining("0xFF21");
    assertThatThrownBy(
            () ->
                new SignatureScheme(
                    "S-X", scheme.signer(), withLengths(scheme.verifier(), 0, 1), "x"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("signature 64 / 65");
    assertThatThrownBy(
            () ->
                new SignatureScheme(
                    "S-X", scheme.signer(), withLengths(scheme.verifier(), 1, 0), "x"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("public key 32 / 33");
    assertThatThrownBy(() -> new SignatureScheme(" ", scheme.signer(), scheme.verifier(), "x"))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new SignatureScheme("S-X", null, scheme.verifier(), "x"))
        .isInstanceOf(NullPointerException.class);
  }

  /** The verifier with its declared public key and signature lengths grown by the given deltas. */
  private static Verifier withLengths(Verifier real, int publicKeyDelta, int signatureDelta) {
    return new Verifier() {
      @Override
      public AlgId algId() {
        return real.algId();
      }

      @Override
      public int publicKeyLength() {
        return real.publicKeyLength() + publicKeyDelta;
      }

      @Override
      public int signatureLength() {
        return real.signatureLength() + signatureDelta;
      }

      @Override
      public PublicKey publicKey(byte[] encoded) throws InvalidKeyException {
        return real.publicKey(encoded);
      }

      @Override
      public boolean verify(PublicKey publicKey, byte[] message, byte[] signature) {
        return real.verify(publicKey, message, signature);
      }
    };
  }

  private static SuiteRegistry.Builder fakeAlgorithms() {
    return SuiteRegistry.builder()
        .algorithm(FakeDiffieHellman.ALG_ID, "Fake DH (test-only)")
        .algorithm(FakeAead.ALG_ID, "Fake AEAD (test-only)")
        .algorithm(FakeKdf.ALG_ID, "Fake KDF (test-only)");
  }

  private static LinkSuite fake(int id) {
    return new LinkSuite(
        SuiteId.of(id),
        "L-FAKE",
        TestSuites.FAKE_DH,
        TestSuites.FAKE_AEAD,
        TestSuites.FAKE_KDF,
        "Test-only fake suite");
  }

  @Test
  void theBuilderRefusesASecondSetOfANameAndASecondDigestForAPurpose() {
    SuiteRegistry shipped = Protocol24Suites.registry();
    SignatureSet signatures = shipped.signatureSetsInOrder().get(0);
    SignatureSet anchor = shipped.anchorSet("anchor-node-v1").orElseThrow();
    SuiteRegistry.Builder builder =
        SuiteRegistry.builder().signatureSet(signatures).anchorSet(anchor);

    for (SignatureSet set : new SignatureSet[] {signatures, anchor}) {
      assertThatThrownBy(() -> builder.signatureSet(set))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining(set.name());
      assertThatThrownBy(() -> builder.anchorSet(set))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining(set.name());
    }

    Digest digest = shipped.fixedPurposeDigest("fingerprint").orElseThrow();
    builder.fixedPurpose("fingerprint", digest).fixedPurpose("fingerprint", digest);
    Digest other =
        new Digest() {
          @Override
          public AlgId algId() {
            return AlgId.of(0xFF22);
          }

          @Override
          public int length() {
            return digest.length();
          }

          @Override
          public byte[] hash(byte[] data) {
            return digest.hash(data);
          }
        };
    assertThatThrownBy(() -> builder.fixedPurpose("fingerprint", other))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("fingerprint");
  }
}
