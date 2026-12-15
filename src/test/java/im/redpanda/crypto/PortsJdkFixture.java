package im.redpanda.crypto;

import java.lang.reflect.Method;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest}: a class in the ports package
 * {@code im.redpanda.crypto} that computes a hash with the JDK and uses reflection. Both are JDK,
 * but neither is in the narrowed JDK whitelist of the ports (MS-CA §8.1: crypto is computed by an
 * adapter). Test source only, so it never reaches the production class set the real rule checks.
 */
public final class PortsJdkFixture {

  private PortsJdkFixture() {}

  /** A real call into {@code MessageDigest}. */
  public static byte[] hash(byte[] data) throws NoSuchAlgorithmException {
    return MessageDigest.getInstance("SHA-256").digest(data);
  }

  /** A real use of {@code java.lang.reflect.Method}. */
  public static String firstMethodName() {
    Method[] methods = PortsJdkFixture.class.getDeclaredMethods();
    return methods.length == 0 ? "" : methods[0].getName();
  }
}
