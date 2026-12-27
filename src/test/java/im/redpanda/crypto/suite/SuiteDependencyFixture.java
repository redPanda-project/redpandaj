package im.redpanda.crypto.suite;

import im.redpanda.routing.FlaschenpostV2;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest}: a {@code crypto.suite} class that
 * reaches into {@code routing}, which the crypto dependency table must reject. Test source only, so
 * it never reaches the production class set the real rule checks.
 */
public final class SuiteDependencyFixture {

  private SuiteDependencyFixture() {}

  /** A class literal, because a constant such as the packet size would be inlined by javac. */
  public static String describe() {
    return FlaschenpostV2.class.getName();
  }
}
