package im.redpanda.crypto.suite;

import java.util.List;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest}: a class of the registry package
 * that hands out a suite's id as text and as a number — no {@code SuiteId} leaves the crypto core,
 * and transport could still {@code switch} over the string. Plus what is allowed: a size under a
 * listed name and a private helper. Test source only, so it never reaches the production class set
 * the real rules check.
 */
public final class SuiteIdLeakFixture {

  private SuiteIdLeakFixture() {}

  public static String idOf(Suite suite) {
    return privateId(suite);
  }

  public static int numberOf(Suite suite) {
    return suite.id().hashCode();
  }

  public static List<String> idsOf(List<Suite> suites) {
    return suites.stream().map(SuiteIdLeakFixture::idOf).toList();
  }

  /** Allowed: a size under a listed name. */
  public static int keyLength(LinkSuite suite) {
    return suite.aead().keyLength();
  }

  private static String privateId(Suite suite) {
    return suite.id().toString();
  }
}
