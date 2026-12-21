package im.redpanda;

import im.redpanda.crypto.provider.bc.BcProviderRegistration;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest} (review round 1 pass 2, finding
 * 6): a top-level class whose name starts with {@code App$}, which {@code App(\$.*)?} took for a
 * nested class of the composition root. It names an adapter. Test source only, never run.
 */
public final class App$DollarFixture {

  private App$DollarFixture() {}

  public static void register() {
    BcProviderRegistration.ensureRegistered();
  }
}
