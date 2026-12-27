package im.redpanda.crypto.suite;

import im.redpanda.crypto.Aead;
import im.redpanda.crypto.DiffieHellman;
import im.redpanda.crypto.Kdf;
import im.redpanda.crypto.SuiteId;

/**
 * Test wiring for the fake suite {@code 0xFF01} (SPEC-crypto-agility §8.2, first acceptance
 * criterion): one fake row per layer, built from fake algorithms, added to the standard rows by
 * nothing but this class. No production code knows the fake suite.
 *
 * <p>Tests of later steps (handshake, onion codec) take their rows from {@link #registry()} too, so
 * that every protocol-level conformance run covers the fake suite.
 *
 * <p>Fakes are never registered via {@code META-INF/services}: the node's registry is built from
 * exactly one {@code AlgorithmProvider} found by {@code ServiceLoader}, and a second registration
 * on the test class path would make it fail (see {@code AlgorithmProvider}). The fake rows exist
 * only in the registry this class builds by hand.
 *
 * <p>This class is the only door: {@code SuiteRegistry.Builder.allowTestOnlySuites()} and {@code
 * StandardSuites} are package-private, so a test of another package cannot build a registry with
 * test-only rows on its own. That is why this class is public and lives in the package of the
 * registry ({@code PublicSuiteApiTest} compiles against it from outside).
 */
public final class TestSuites {

  /** The test-only suite id; the same number is registered once per layer. */
  public static final SuiteId FAKE_SUITE_ID = SuiteId.of(0xFF01);

  /** Deliberately not 2048: a codec that hard-codes today's cell size fails on the fake suite. */
  public static final int FAKE_CELL_SIZE = 1024;

  static final DiffieHellman FAKE_DH =
      new FakeDiffieHellman(Protocol23Suites.link().keyAgreement());
  static final Aead FAKE_AEAD = new FakeAead();
  static final Kdf FAKE_KDF = new FakeKdf();

  private static final String PURPOSE = "Test-only fake suite";

  private static final SuiteRegistry REGISTRY =
      SuiteRegistry.builder()
          .from(Protocol23Suites.registry())
          .allowTestOnlySuites()
          .algorithm(FakeDiffieHellman.ALG_ID, "Fake DH (test-only)")
          .algorithm(FakeAead.ALG_ID, "Fake AEAD (test-only)")
          .algorithm(FakeKdf.ALG_ID, "Fake KDF (test-only)")
          .link(fakeLink())
          .onion(fakeOnion())
          .e2e(fakeE2e())
          .build();

  private static final SuiteRegistry KEM_REGISTRY =
      SuiteRegistry.builder()
          .from(Protocol23Suites.registry())
          .allowTestOnlySuites()
          .algorithm(FakeKem.ALG_ID, "Fake KEM (test-only)")
          .algorithm(FakeDiffieHellman.ALG_ID, "Fake DH (test-only)")
          .algorithm(FakeAead.ALG_ID, "Fake AEAD (test-only)")
          .algorithm(FakeKdf.ALG_ID, "Fake KDF (test-only)")
          .link(fakeKemLink())
          .onion(fakeOnion())
          .e2e(fakeE2e())
          .build();

  private TestSuites() {}

  /**
   * {@link #registry()} with the fake LINK row over a KEM in place of the one over a
   * Diffie-Hellman: what protocol-24 conformance runs take their rows from.
   */
  public static SuiteRegistry kemRegistry() {
    return KEM_REGISTRY;
  }

  /**
   * The fake LINK row {@code 0xFF01} of protocol 24, equal to {@code
   * kemRegistry().link(FAKE_SUITE_ID)}.
   */
  public static LinkSuite fakeKemLink() {
    return LinkSuite.overKem(FAKE_SUITE_ID, "L-FAKE", new FakeKem(), FAKE_AEAD, FAKE_KDF, PURPOSE);
  }

  /** {@code base} with the fake LINK row over a KEM: a build that ships one suite more. */
  public static SuiteRegistry withFakeKemLink(SuiteRegistry base) {
    return SuiteRegistry.builder()
        .from(base)
        .allowTestOnlySuites()
        .algorithm(FakeKem.ALG_ID, "Fake KEM (test-only)")
        .algorithm(FakeAead.ALG_ID, "Fake AEAD (test-only)")
        .algorithm(FakeKdf.ALG_ID, "Fake KDF (test-only)")
        .link(fakeKemLink())
        .build();
  }

  /** The standard rows plus the fake suite {@code 0xFF01} in every layer. */
  public static SuiteRegistry registry() {
    return REGISTRY;
  }

  /** The standard registry, exactly as the node builds it. */
  public static SuiteRegistry standardRegistry() {
    return Protocol23Suites.registry();
  }

  /**
   * The fake LINK row {@code 0xFF01}, equal to {@code registry().link(FAKE_SUITE_ID)}. This is how
   * tests of other packages (transport) get a suite whose every length differs from today's.
   */
  public static LinkSuite fakeLink() {
    return new LinkSuite(FAKE_SUITE_ID, "L-FAKE", FAKE_DH, FAKE_AEAD, FAKE_KDF, PURPOSE);
  }

  /**
   * The fake ONION row {@code 0xFF01}, equal to {@code registry().onion(FAKE_SUITE_ID)}; its cell
   * size is {@link #FAKE_CELL_SIZE}. For tests of other packages (routing).
   */
  public static OnionSuite fakeOnion() {
    return new OnionSuite(
        FAKE_SUITE_ID, "O-FAKE", FAKE_DH, FAKE_AEAD, FAKE_KDF, FAKE_CELL_SIZE, PURPOSE);
  }

  /** The fake E2E row {@code 0xFF01}, equal to {@code registry().e2e(FAKE_SUITE_ID)}. */
  public static E2eSuite fakeE2e() {
    return new E2eSuite(FAKE_SUITE_ID, "E-FAKE", FAKE_DH, FAKE_AEAD, FAKE_KDF, PURPOSE);
  }
}
