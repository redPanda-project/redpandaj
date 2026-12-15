package im.redpanda.crypto.suite;

import java.lang.reflect.Method;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest}: a {@code crypto.suite} class that
 * computes a hash with the JDK and uses reflection. Both are JDK, but neither is in the narrowed
 * JDK whitelist of the registry (MS-CA §8.1: crypto is computed by an adapter). Test source only,
 * so it never reaches the production class set the real rule checks.
 */
public final class SuiteJdkFixture {

  private SuiteJdkFixture() {}

  /** A real call into {@code MessageDigest}. */
  public static byte[] hash(byte[] data) throws NoSuchAlgorithmException {
    return MessageDigest.getInstance("SHA-256").digest(data);
  }

  /** A real use of {@code java.lang.reflect.Method}. */
  public static String firstMethodName() {
    Method[] methods = SuiteJdkFixture.class.getDeclaredMethods();
    return methods.length == 0 ? "" : methods[0].getName();
  }
}
