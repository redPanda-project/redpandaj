package im.redpanda.core;

import im.redpanda.crypto.AlgId;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest} (review round 1 pass 2, 02-1): a
 * separate top-level class whose name only looks like a nested class of {@link WireRegistry} — a
 * {@code $} is legal in a Java name. It loads the adapter by name and calls it reflectively. The
 * reflection exemption is the real {@code WireRegistry} and its real nested classes, so this must
 * be reported. Test source only, never run.
 */
public final class WireRegistry$Bypass {

  private WireRegistry$Bypass() {}

  /** Raw X25519 by reflection. */
  public static Object rawDiffieHellman(AlgId x25519) throws Exception {
    Class<?> provider = Class.forName("im.redpanda.crypto.provider.bc.BcAlgorithmProvider");
    Object instance = provider.getDeclaredConstructor().newInstance();
    return provider.getMethod("diffieHellman", AlgId.class).invoke(instance, x25519);
  }
}
