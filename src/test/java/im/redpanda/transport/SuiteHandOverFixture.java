package im.redpanda.transport;

import im.redpanda.crypto.Aead;
import im.redpanda.crypto.Signer;
import im.redpanda.crypto.suite.LinkSuite;
import im.redpanda.crypto.suite.OnionSuite;
import im.redpanda.crypto.suite.Protocol23Suites;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest} (review round 1 pass 2, J7r-4): a
 * class outside the crypto core that hands a suite on without returning it from an entry point — a
 * callback, a global holder, a public reference field, a setter, a constructor and an array of
 * ports, none of them on the pinned list. Plus what is allowed (private members, a lambda) and what
 * cannot be seen (a suite as {@code Object}). Test source only, so it never reaches the production
 * class set.
 */
public final class SuiteHandOverFixture {

  public static LinkSuite holder;

  public final AtomicReference<Aead> aeadReference = new AtomicReference<>();

  private static LinkSuite ownSuite;

  SuiteHandOverFixture(OnionSuite onion) {
    aeadReference.set(onion.aead());
  }

  public static void withLinkSuite(Consumer<LinkSuite> callback) {
    callback.accept(Protocol23Suites.link());
  }

  void setHolder(LinkSuite suite) {
    holder = suite;
  }

  protected static Optional<Signer>[] signers() {
    return null;
  }

  /** Invisible: an Object is no suite type (documented in the "cannot see" block). */
  public static Object linkSuiteAsObject() {
    return Protocol23Suites.link();
  }

  /** Allowed: private, and a lambda (a private synthetic method). */
  private static int privateUse(LinkSuite suite) {
    Consumer<LinkSuite> lambda = s -> ownSuite = s;
    lambda.accept(suite);
    return suite.aead().tagLength();
  }
}
