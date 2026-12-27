package im.redpanda.transport;

import im.redpanda.crypto.Aead;
import im.redpanda.crypto.Signer;
import im.redpanda.crypto.suite.LinkSuite;
import im.redpanda.crypto.suite.OnionSuite;
import im.redpanda.crypto.suite.Protocol23Suites;
import java.util.Optional;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest}: an entry point that picks its
 * suite from {@code Protocol23Suites} — allowed for the listed entry points — and then hands it, or
 * a port of it, out through public accessors and a public field, so that its callers pick the suite
 * without naming {@code Protocol23Suites}. Plus what is allowed: a private accessor, a private
 * field and a method that takes a suite. Test source only, so it never reaches the production class
 * set the real rules check.
 */
public final class EntryPointSuiteFixture {

  public static LinkSuite published;

  private final LinkSuite linkSuite = ownSuite();

  public static LinkSuite protocol23LinkSuite() {
    return Protocol23Suites.link();
  }

  public Optional<Aead> aead() {
    return Optional.of(linkSuite.aead());
  }

  protected Signer signer() {
    return Protocol23Suites.signature().signer();
  }

  /** Allowed: taking a suite is how codecs get theirs. */
  public int seal(LinkSuite suite) {
    return suite.aead().tagLength();
  }

  private static LinkSuite ownSuite() {
    return Protocol23Suites.link();
  }

  /** Nested classes of an entry point count as the entry point. */
  public static final class Nested {
    public OnionSuite onion() {
      return Protocol23Suites.onion();
    }
  }
}
