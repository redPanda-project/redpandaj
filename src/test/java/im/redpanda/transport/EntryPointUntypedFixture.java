package im.redpanda.transport;

import im.redpanda.crypto.suite.LinkSuite;
import im.redpanda.crypto.suite.Protocol23Suites;
import java.util.List;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest} (review round 1 pass 2, finding
 * 2): an entry point that hands its suite out without a suite type in any signature — a generic
 * accessor ({@code LinkSuite s = EntryPointUntypedFixture.anything();} compiles without a cast), a
 * raw callback, a wildcard supplier, a plain {@code Object}, a public {@code Object} field and a
 * {@code List<Object>}. Plus what passes: private generics, typed members, a pinned {@code
 * equals(Object)}, and an anonymous class capturing the suite (its synthetic {@code val$suite} is
 * package-private, and nobody can reach it; finding 9). Test source only.
 */
public final class EntryPointUntypedFixture {

  public static Object published = Protocol23Suites.link();

  private final LinkSuite held = ownSuite();

  @SuppressWarnings("unchecked")
  public static <T> T anything() {
    return (T) Protocol23Suites.link();
  }

  @SuppressWarnings({"rawtypes", "unchecked"})
  public static void withRaw(Consumer callback) {
    callback.accept(Protocol23Suites.link());
  }

  public static Supplier<?> supplier() {
    return Protocol23Suites::link;
  }

  public static Object asObject() {
    return Protocol23Suites.link();
  }

  public static List<Object> asList() {
    return List.of(Protocol23Suites.link());
  }

  /** Allowed: typed and suite-free. */
  public static int allowedTagLength() {
    return ownSuite().aead().tagLength();
  }

  /** Allowed: an anonymous class that captures the suite gets a synthetic val$ field. */
  public static Runnable allowedCapture() {
    LinkSuite suite = ownSuite();
    return new Runnable() {
      @Override
      public void run() {
        suite.aead().tagLength();
      }
    };
  }

  /** Allowed by the pin the test passes. */
  @Override
  public boolean equals(Object other) {
    return other == this;
  }

  @Override
  public int hashCode() {
    return held.aead().tagLength();
  }

  @SuppressWarnings("unchecked")
  private static <T> T allowedPrivateGeneric() {
    return (T) Protocol23Suites.link();
  }

  private static LinkSuite ownSuite() {
    return allowedPrivateGeneric();
  }
}
