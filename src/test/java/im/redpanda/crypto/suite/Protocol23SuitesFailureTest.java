package im.redpanda.crypto.suite;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.crypto.AlgorithmProvider;
import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Enumeration;
import java.util.List;
import java.util.ServiceConfigurationError;
import java.util.ServiceLoader;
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

  /**
   * J1-2/J2-7: no registration at all. The thread's context class loader (the test class path) does
   * see the real registration, so this case also shows that the lookup does not use it.
   */
  @Test
  void noRegisteredProviderIsAStartupErrorThatNamesTheServiceFile() throws Exception {
    assertThat(
            ServiceLoader.load(
                    AlgorithmProvider.class, Thread.currentThread().getContextClassLoader())
                .findFirst())
        .as("precondition: the context class loader would find the real provider")
        .isPresent();

    try (IsolatedCrypto isolated = isolated()) {
      for (String accessor : ACCESSORS) {
        assertThat(isolated.failureOf(accessor))
            .as(accessor)
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("no AlgorithmProvider registered")
            .hasMessageContaining(SERVICE);
      }
    }
  }

  @Test
  void twoRegisteredProvidersAreAStartupErrorThatNamesBoth() throws Exception {
    try (IsolatedCrypto isolated =
        isolated(MissingLibraryProviderFixture.class, ReentrantProviderFixture.class)) {
      for (String accessor : ACCESSORS) {
        assertThat(isolated.failureOf(accessor))
            .as(accessor)
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("exactly one AlgorithmProvider expected, found 2")
            .hasMessageContaining(MissingLibraryProviderFixture.class.getName())
            .hasMessageContaining(ReentrantProviderFixture.class.getName());
      }
    }
  }

  @Test
  void aProviderWhoseConstructorThrowsIsKeptWithItsRootCause() throws Exception {
    try (IsolatedCrypto isolated = isolated(ThrowingProviderFixture.class)) {
      for (String accessor : ACCESSORS) {
        assertThat(isolated.failureOf(accessor))
            .as(accessor)
            .isInstanceOf(IllegalStateException.class)
            .hasMessageStartingWith(
                "crypto registry could not be built: java.util.ServiceConfigurationError: ")
            .hasMessageEndingWith(
                "; caused by java.lang.IllegalStateException: " + ThrowingProviderFixture.MESSAGE)
            .hasCauseInstanceOf(ServiceConfigurationError.class)
            .hasRootCauseMessage(ThrowingProviderFixture.MESSAGE);
      }
    }
  }

  /**
   * A second provider is the configuration error whatever the constructors do, so the message says
   * so first and names both, in either order, followed by the constructor failure.
   */
  @Test
  void twoProvidersOneOfWhichThrowsReportBothTheCountAndTheFailure() throws Exception {
    List<List<Class<? extends AlgorithmProvider>>> orders =
        List.of(
            List.of(ThrowingProviderFixture.class, MissingLibraryProviderFixture.class),
            List.of(MissingLibraryProviderFixture.class, ThrowingProviderFixture.class));
    for (List<Class<? extends AlgorithmProvider>> order : orders) {
      try (IsolatedCrypto isolated = isolated(order)) {
        String expected =
            "crypto registry could not be built: java.lang.IllegalStateException: crypto registry:"
                + " exactly one AlgorithmProvider expected, found 2 via "
                + SERVICE
                + ": "
                + order.stream().map(Class::getName).toList()
                + "; java.util.ServiceConfigurationError: "
                + AlgorithmProvider.class.getName()
                + ": Provider "
                + ThrowingProviderFixture.class.getName()
                + " could not be instantiated; caused by java.lang.IllegalStateException: "
                + ThrowingProviderFixture.MESSAGE;
        for (String accessor : ACCESSORS) {
          Throwable failure = isolated.failureOf(accessor);
          assertThat(failure).as(accessor + " " + order).hasMessage(expected);
          assertThat(failure.getCause().getSuppressed())
              .as(accessor + " " + order)
              .singleElement()
              .isInstanceOf(ServiceConfigurationError.class);
        }
      }
    }
  }

  @Test
  void twoProvidersThatBothThrowReportTheCountAndBothFailures() throws Exception {
    try (IsolatedCrypto isolated =
        isolated(ThrowingProviderFixture.class, ErrorProviderFixture.InConstructor.class)) {
      for (String accessor : ACCESSORS) {
        Throwable failure = isolated.failureOf(accessor);
        assertThat(failure)
            .as(accessor)
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("exactly one AlgorithmProvider expected, found 2")
            .hasMessageContaining(
                "caused by java.lang.IllegalStateException: "
                    + ThrowingProviderFixture.MESSAGE
                    + "; and java.util.ServiceConfigurationError: ")
            .hasMessageEndingWith(
                "; caused by "
                    + ErrorProviderFixture.FixtureError.class.getName()
                    + ": "
                    + ErrorProviderFixture.MESSAGE);
        assertThat(failure.getCause().getSuppressed()).as(accessor).hasSize(2);
      }
    }
  }

  /** Not only a LinkageError: any Error a lookup throws is kept like the other failures. */
  @Test
  void anErrorFromALookupIsKeptAndReportedByEveryAccessor() throws Exception {
    try (IsolatedCrypto isolated = isolated(ErrorProviderFixture.class)) {
      Throwable first = isolated.failureOf("link");

      assertThat(first)
          .isInstanceOf(IllegalStateException.class)
          .hasMessage(
              "crypto registry could not be built: "
                  + ErrorProviderFixture.FixtureError.class.getName()
                  + ": "
                  + ErrorProviderFixture.MESSAGE);
      assertThat(first.getCause().getClass().getName())
          .isEqualTo(ErrorProviderFixture.FixtureError.class.getName());
      for (String accessor : ACCESSORS) {
        assertThat(isolated.failureOf(accessor))
            .as(accessor)
            .hasMessage(first.getMessage())
            .cause()
            .isSameAs(first.getCause());
      }
    }
  }

  @Test
  void anErrorFromAConstructorIsKeptWithItsRootCause() throws Exception {
    try (IsolatedCrypto isolated = isolated(ErrorProviderFixture.InConstructor.class)) {
      for (String accessor : ACCESSORS) {
        assertThat(isolated.failureOf(accessor))
            .as(accessor)
            .isInstanceOf(IllegalStateException.class)
            .hasMessageStartingWith(
                "crypto registry could not be built: java.util.ServiceConfigurationError: ")
            .hasMessageEndingWith(
                "; caused by "
                    + ErrorProviderFixture.FixtureError.class.getName()
                    + ": "
                    + ErrorProviderFixture.MESSAGE)
            .hasCauseInstanceOf(ServiceConfigurationError.class);
      }
    }
  }

  /**
   * A VirtualMachineError from a constructor reaches discovery wrapped in a
   * ServiceConfigurationError. That wrapper is kept like any other constructor failure, so the
   * startup check sees an IllegalStateException that names the cause on every call, with one
   * provider and with two.
   */
  @Test
  void aVirtualMachineErrorFromAConstructorIsKeptWrappedAndReportedByEveryAccessor()
      throws Exception {
    String cause = "; caused by java.lang.StackOverflowError: " + FatalErrorProviderFixture.MESSAGE;
    List<List<Class<? extends AlgorithmProvider>>> cases =
        List.of(
            List.of(FatalErrorProviderFixture.class),
            List.of(MissingLibraryProviderFixture.class, FatalErrorProviderFixture.class));
    for (List<Class<? extends AlgorithmProvider>> providers : cases) {
      try (IsolatedCrypto isolated = isolated(providers)) {
        Throwable first = isolated.failureOf("link");
        assertThat(first)
            .as(providers.toString())
            .isInstanceOf(IllegalStateException.class)
            .hasMessageStartingWith("crypto registry could not be built: ")
            .hasMessageEndingWith(cause);
        if (providers.size() == 2) {
          assertThat(first)
              .as(providers.toString())
              .hasMessageContaining("exactly one AlgorithmProvider expected, found 2");
          assertThat(first.getCause().getSuppressed())
              .as(providers.toString())
              .singleElement()
              .isInstanceOf(ServiceConfigurationError.class)
              .extracting(Throwable::getCause)
              .isInstanceOf(StackOverflowError.class);
        } else {
          assertThat(first)
              .hasCauseInstanceOf(ServiceConfigurationError.class)
              .hasRootCauseInstanceOf(StackOverflowError.class);
        }
        for (int round = 0; round < 2; round++) {
          for (String accessor : ACCESSORS) {
            assertThat(isolated.failureOf(accessor))
                .as(accessor + " " + providers)
                .isInstanceOf(IllegalStateException.class)
                .hasMessage(first.getMessage())
                .cause()
                .isSameAs(first.getCause());
          }
        }
      }
    }
  }

  /**
   * A VirtualMachineError thrown as itself (here from a lookup) is not kept: it leaves the holder's
   * static initialiser as it is (the JVM wraps only exceptions, not errors, in
   * ExceptionInInitializerError), and later callers get the JVM's NoClassDefFoundError.
   */
  @Test
  void anUnwrappedVirtualMachineErrorIsNotKeptButPropagates() throws Exception {
    try (IsolatedCrypto isolated = isolated(FatalErrorProviderFixture.InLookup.class)) {
      assertThat(isolated.failureOf("link"))
          .isExactlyInstanceOf(StackOverflowError.class)
          .hasMessage(FatalErrorProviderFixture.MESSAGE);
      for (String accessor : ACCESSORS) {
        assertThat(isolated.failureOf(accessor))
            .as(accessor)
            .isInstanceOf(NoClassDefFoundError.class);
      }
    }
  }

  /** A second copy of the crypto classes whose service file lists exactly these providers. */
  @SafeVarargs
  private IsolatedCrypto isolated(Class<? extends AlgorithmProvider>... providers)
      throws Exception {
    return isolated(List.of(providers));
  }

  private IsolatedCrypto isolated(List<Class<? extends AlgorithmProvider>> providers)
      throws Exception {
    List<URL> services = new ArrayList<>();
    if (!providers.isEmpty()) {
      StringBuilder lines = new StringBuilder();
      for (Class<? extends AlgorithmProvider> provider : providers) {
        lines.append(provider.getName()).append('\n');
      }
      Path file = Files.createTempFile(temp, "providers", ".services");
      Files.writeString(file, lines);
      services.add(file.toUri().toURL());
    }
    URL[] classPath = {
      locationOf(Protocol23Suites.class), locationOf(Protocol23SuitesFailureTest.class)
    };
    return new IsolatedCrypto(classPath, services);
  }

  private static URL locationOf(Class<?> type) {
    return type.getProtectionDomain().getCodeSource().getLocation();
  }

  /**
   * Defines every {@code im.redpanda.crypto..} class itself instead of asking its parent, and
   * answers the service lookup with the service files of the test (none, or one listing the
   * providers of the case).
   */
  private static final class IsolatedCrypto extends URLClassLoader {

    private final List<URL> services;

    IsolatedCrypto(URL[] classPath, List<URL> services) {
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
        return Collections.enumeration(services);
      }
      return super.getResources(name);
    }
  }
}
