package im.redpanda.testutil;

import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.Enumeration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * A second copy of the node's classes ({@code im.redpanda..}, production and test) in a class
 * loader of its own, whose crypto registry is built from the one {@code AlgorithmProvider} the test
 * names. The registry of {@code Protocol23Suites} is built once per class, and in a test JVM it has
 * long been built successfully; this is how a test sees the node with a broken registry. Everything
 * outside {@code im.redpanda..} (JDK, Log4j, Gson, ...) is shared with the test, so log lines of
 * the copy reach the test's appenders.
 */
public final class IsolatedNodeClasses extends URLClassLoader {

  private static final String SERVICE = "META-INF/services/im.redpanda.crypto.AlgorithmProvider";

  private final URL services;
  private final Set<String> hidden = ConcurrentHashMap.newKeySet();

  private IsolatedNodeClasses(URL[] classPath, URL services) {
    super(classPath, IsolatedNodeClasses.class.getClassLoader());
    this.services = services;
  }

  /**
   * The node's classes with {@code provider} as the only registered {@code AlgorithmProvider}.
   *
   * @param productionClass any production class (locates the production class path)
   * @param provider the provider class (a test class with a public no-argument constructor)
   * @param temp a directory for the service registration file
   */
  public static IsolatedNodeClasses withProvider(
      Class<?> productionClass, Class<?> provider, Path temp) throws IOException {
    Path registration = Files.createTempFile(temp, provider.getSimpleName(), ".services");
    Files.writeString(registration, provider.getName() + "\n");
    URL[] classPath = {locationOf(productionClass), locationOf(provider)};
    return new IsolatedNodeClasses(classPath, registration.toUri().toURL());
  }

  /** The same copy, which also sees the test classes where {@code testClass} comes from. */
  public IsolatedNodeClasses seeing(Class<?> testClass) {
    addURL(locationOf(testClass));
    return this;
  }

  /**
   * Hides the named classes from the node's classes in this loader, the way a jar that lacks them
   * would: a node class that refers to one gets a {@link NoClassDefFoundError} on first use. Only
   * direct references from {@code im.redpanda..} classes are affected; library classes resolve
   * their own references through the shared loader.
   */
  public IsolatedNodeClasses hiding(String... classNames) {
    hidden.addAll(List.of(classNames));
    return this;
  }

  private static URL locationOf(Class<?> type) {
    return type.getProtectionDomain().getCodeSource().getLocation();
  }

  /**
   * Calls the static method {@code name} of the copy of {@code type}, also a non-public one, and
   * returns its result or rethrows what it threw, unwrapped.
   */
  public Object invokeStatic(Class<?> type, String name, Class<?>[] parameterTypes, Object... args)
      throws Throwable {
    Class<?> copy = loadClass(type.getName());
    if (copy == type) {
      throw new AssertionError(type + " was not isolated");
    }
    Method method = copy.getDeclaredMethod(name, parameterTypes);
    method.setAccessible(true);
    try {
      return method.invoke(null, args);
    } catch (InvocationTargetException e) {
      throw e.getCause();
    }
  }

  @Override
  protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
    if (hidden.contains(name)) {
      throw new ClassNotFoundException(name + " is hidden by the test");
    }
    if (!name.startsWith("im.redpanda.")) {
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
