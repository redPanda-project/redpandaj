package im.redpanda.transport;

import java.util.Properties;
import java.util.function.UnaryOperator;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest}: a {@code transport} class that
 * writes the system properties — the seed source of {@code SecureRandom} ({@code
 * java.security.egd}), a property cleared through a method reference, all of them replaced. Test
 * source only, so it never reaches the production class set the real rules check.
 */
public final class TransportSystemPropertyFixture {

  private TransportSystemPropertyFixture() {}

  /** Points {@code SecureRandom}'s seed at a source of the caller's choice. */
  public static void weakEgd() {
    System.setProperty("java.security.egd", "file:/dev/zero");
  }

  /** An overload of a pinned site, which the pin by name alone admitted (review 08-2). */
  public static void weakEgd(String source) {
    System.setProperty("java.security.egd", source);
  }

  /** The same through a method reference, which is no call instruction. */
  public static String clearByReference() {
    UnaryOperator<String> clear = System::clearProperty;
    return clear.apply("securerandom.source");
  }

  public static void replaceAll(Properties properties) {
    System.setProperties(properties);
  }

  /** Allowed by this rule: reading. */
  public static String allowedRead() {
    return System.getProperty("user.home");
  }
}
