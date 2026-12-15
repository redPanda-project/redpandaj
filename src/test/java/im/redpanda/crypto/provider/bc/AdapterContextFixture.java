package im.redpanda.crypto.provider.bc;

import im.redpanda.transport.Peer;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest}: a class in the adapter package
 * that knows a context ({@code transport}), which the crypto dependency table must reject (an
 * adapter implements ports and wraps its library, nothing else). Test source only, so it never
 * reaches the production class set the real rule checks.
 */
public final class AdapterContextFixture {

  private AdapterContextFixture() {}

  /** A class literal: a dependency that javac cannot inline away. */
  public static String describe() {
    return Peer.class.getName();
  }
}
