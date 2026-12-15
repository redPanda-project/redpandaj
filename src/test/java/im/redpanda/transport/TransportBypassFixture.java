package im.redpanda.transport;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.AlgorithmProvider;
import im.redpanda.crypto.DiffieHellman;
import im.redpanda.crypto.SuiteId;
import java.beans.Introspector;
import java.lang.invoke.MethodHandles;
import java.util.ServiceLoader;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest}: a context class that gets raw
 * ports without naming an adapter (review 02-1): through the {@code AlgorithmProvider} SPI and
 * {@code ServiceLoader} with an id named by number, or through an adapter loaded by name and
 * reflection ({@code Class}, {@code ClassLoader}, {@code java.lang.invoke}, {@code java.beans}).
 * Test source only, never run.
 */
public final class TransportBypassFixture {

  private TransportBypassFixture() {}

  /** Raw X25519 without a suite: the SPI, the service loader and a number. */
  public static DiffieHellman throughTheSpi() {
    AlgorithmProvider provider =
        ServiceLoader.load(AlgorithmProvider.class).findFirst().orElseThrow();
    return provider.diffieHellman(AlgId.of(0x0181)).orElseThrow();
  }

  /** A suite named by number. */
  public static String suiteByNumber() {
    return SuiteId.of(0x0100).toString();
  }

  /** The adapter by name, called reflectively. */
  public static Object byName() throws Exception {
    Class<?> provider = Class.forName("im.redpanda.crypto.provider.bc.BcAlgorithmProvider");
    Object instance = provider.getDeclaredConstructor().newInstance();
    ClassLoader.getSystemClassLoader().loadClass("im.redpanda.crypto.provider.bc.BcX25519");
    MethodHandles.lookup().findVirtual(provider, "toString", null);
    Introspector.getBeanInfo(provider);
    return provider.getMethod("diffieHellman", AlgId.class).invoke(instance, (Object) null);
  }
}
