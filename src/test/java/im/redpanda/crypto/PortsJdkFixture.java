package im.redpanda.crypto;

import java.io.IOException;
import java.lang.reflect.Method;
import java.nio.channels.SocketChannel;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.SplittableRandom;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest}: a class in the ports package
 * {@code im.redpanda.crypto} that computes a hash with the JDK, uses reflection, makes randomness
 * with the generators of {@code java.util} and opens a socket. All of it is JDK, but none is in the
 * narrowed JDK whitelist of the ports (MS-CA §8.1: crypto is computed by an adapter). Test source
 * only, so it never reaches the production class set the real rule checks.
 */
public final class PortsJdkFixture {

  private PortsJdkFixture() {}

  /** A real call into {@code MessageDigest}. */
  public static byte[] hash(byte[] data) throws NoSuchAlgorithmException {
    return MessageDigest.getInstance("SHA-256").digest(data);
  }

  public static int threadLocalRandom() {
    return ThreadLocalRandom.current().nextInt();
  }

  public static long splittableRandom() {
    return new SplittableRandom().nextLong();
  }

  public static SocketChannel socket() throws IOException {
    return SocketChannel.open();
  }

  /** On the allow-list's class System only for the registry generator, and banned as a member. */
  public static String systemProperty() {
    return System.getProperty("rp.linkSuite");
  }

  public static void shuffle(java.util.List<String> rows) {
    java.util.Collections.shuffle(rows);
  }

  /** A real use of {@code java.lang.reflect.Method}. */
  public static String firstMethodName() {
    Method[] methods = PortsJdkFixture.class.getDeclaredMethods();
    return methods.length == 0 ? "" : methods[0].getName();
  }
}
