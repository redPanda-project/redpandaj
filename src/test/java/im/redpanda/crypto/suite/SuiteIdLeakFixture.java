package im.redpanda.crypto.suite;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest}: a class of the registry package
 * that hands a suite's id out as text and as a number, under names that look harmless ({@code
 * name}, a {@code ...Length}) — no {@code SuiteId} leaves the crypto core, and transport could
 * still {@code switch} over the string. {@code TransportIdLeakFixture} calls them. Test source
 * only, so it never reaches the production class set the real rules check.
 */
public final class SuiteIdLeakFixture {

  private SuiteIdLeakFixture() {}

  public static String name(Suite suite) {
    return suite.id().toString();
  }

  public static int idLength(Suite suite) {
    return suite.id().hashCode();
  }

  public static String idOf(Suite suite) {
    return String.valueOf(suite.id());
  }
}
