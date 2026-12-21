package im.redpanda.crypto;

import com.google.gson.Gson;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest}: a class in the ports package
 * {@code im.redpanda.crypto} that uses a library, which the crypto dependency table must reject
 * (the ports depend on the JDK only). Test source only, so it never reaches the production class
 * set the real rule checks.
 */
public final class PortsDependencyFixture {

  private PortsDependencyFixture() {}

  /** A class literal: a dependency that javac cannot inline away. */
  public static String describe() {
    return Gson.class.getName();
  }
}
