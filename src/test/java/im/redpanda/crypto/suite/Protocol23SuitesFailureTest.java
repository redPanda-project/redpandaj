package im.redpanda.crypto.suite;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.crypto.AlgorithmProvider;
import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.Enumeration;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The failure paths of {@link Protocol23Suites}. Its registry is built once per class, and in this
 * JVM it has long been built successfully, so each case here loads a second copy of the crypto
 * classes through its own class loader and hands that copy a broken provider.
 */
class Protocol23SuitesFailureTest {

  private static final String SERVICE = "META-INF/services/" + AlgorithmProvider.class.getName();
  private static final List<String> ACCESSORS = List.of("link", "onion", "e2e", "signature");

  @TempDir Path temp;

  /** The javadoc of the holder promises it: the cause is kept, not only shown to the first. */
  @Test
  void aLinkageErrorWhileBuildingIsKeptAndReportedByEveryAccessorEveryTime() throws Exception {
    try (IsolatedCrypto isolated = isolated(MissingLibraryProviderFixture.class)) {
      Throwable first = isolated.failureOf("link");

      assertThat(first)
          .isInstanceOf(IllegalStateException.class)
          .hasMessage(
              "crypto registry could not be built: java.lang.NoClassDefFoundError: "
                  + MissingLibraryProviderFixture.MISSING_CLASS)
          .hasCauseInstanceOf(NoClassDefFoundError.class);
      for (int round = 0; round < 2; round++) {
        for (String accessor : ACCESSORS) {
          assertThat(isolated.failureOf(accessor))
              .as(accessor)
              .isInstanceOf(IllegalStateException.class)
              .hasMessage(first.getMessage())
              .cause()
              .isSameAs(first.getCause());
        }
      }
    }
  }

  @Test
  void reEntrantUseWhileBuildingIsAClearErrorInsteadOfANullPointerException() throws Exception {
    try (IsolatedCrypto isolated = isolated(ReentrantProviderFixture.class)) {
      for (String accessor : ACCESSORS) {
        assertThat(isolated.failureOf(accessor))
            .as(accessor)
            .isInstanceOf(IllegalStateException.class)
            .hasMessageStartingWith("crypto registry could not be built: ")
            .hasMessageContaining("re-entrant use of Protocol23Suites")
            .hasCauseInstanceOf(IllegalStateException.class)
            .hasRootCauseMessage(
                "crypto registry: re-entrant use of Protocol23Suites while it builds the"
                    + " registry; an AlgorithmProvider and its adapters must not ask"
                    + " Protocol23Suites for a suite");
      }
    }
  }

  private IsolatedCrypto isolated(Class<? extends AlgorithmProvider> provider) throws Exception {
    Path services = temp.resolve(provider.getSimpleName() + ".services");
    Files.writeString(services, provider.getName() + "\n");
    URL[] classPath = {locationOf(Protocol23Suites.class), locationOf(provider)};
    return new IsolatedCrypto(classPath, services.toUri().toURL());
  }

  private static URL locationOf(Class<?> type) {
    return type.getProtectionDomain().getCodeSource().getLocation();
  }

  /**
   * Defines every {@code im.redpanda.crypto..} class itself instead of asking its parent, and
   * answers the service lookup with the one provider of the test.
   */
  private static final class IsolatedCrypto extends URLClassLoader {

    private final URL services;

    IsolatedCrypto(URL[] classPath, URL services) {
      super(classPath, Protocol23SuitesFailureTest.class.getClassLoader());
      this.services = services;
    }

    /** Calls a static accessor of the isolated {@code Protocol23Suites}; returns what it threw. */
    Throwable failureOf(String accessor) throws ReflectiveOperationException {
      Class<?> suites = loadClass(Protocol23Suites.class.getName());
      assertThat(suites).isNotSameAs(Protocol23Suites.class);
      try {
        Object result = suites.getMethod(accessor).invoke(null);
        throw new AssertionError(accessor + "() returned " + result);
      } catch (InvocationTargetException e) {
        return e.getCause();
      }
    }

    @Override
    protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
      if (!name.startsWith("im.redpanda.crypto.")) {
        return super.loadClass(name, resolve);
      }
      synchronized (getClassLoadingLock(name)) {
        Class<?> loaded = findLoadedClass(name);
        if (loaded == null) {
          loaded = findClass(name);
        }
        if (resolve) {
          resolveClass(loaded);
        }
        return loaded;
      }
    }

    @Override
    public Enumeration<URL> getResources(String name) throws IOException {
      if (SERVICE.equals(name)) {
        return Collections.enumeration(List.of(services));
      }
      return super.getResources(name);
    }
  }
}
