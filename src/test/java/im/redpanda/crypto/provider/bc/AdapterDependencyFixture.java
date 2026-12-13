package im.redpanda.crypto.provider.bc;

import im.redpanda.crypto.suite.Protocol23Suites;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest}: a class in the adapter package
 * that knows the registry, which the crypto dependency table must reject (an adapter implements
 * ports and wraps its library, nothing else). Test source only, so it never reaches the production
 * class set the real rule checks.
 */
public final class AdapterDependencyFixture {

  private AdapterDependencyFixture() {}

  /** A class literal: a dependency that javac cannot inline away. */
  public static String describe() {
    return Protocol23Suites.class.getName();
  }
}
