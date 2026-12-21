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

  /** Of the JDK an adapter gets the pure part and its crypto, not files or the environment. */
  public static byte[] keyFromFile(java.nio.file.Path path) throws java.io.IOException {
    return java.nio.file.Files.readAllBytes(path);
  }

  public static String keyFromEnvironment() {
    return System.getenv("RP_KEY");
  }
}
