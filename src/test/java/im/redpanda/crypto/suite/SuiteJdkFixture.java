package im.redpanda.crypto.suite;

import java.io.IOException;
import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Random;
import java.util.random.RandomGenerator;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest}: a {@code crypto.suite} class that
 * computes a hash with the JDK, uses reflection, makes randomness with {@code java.util} and reads
 * a file — which only the registry generator {@code CryptoRegistry} may (it writes the registry
 * files). All of it is JDK, but none is in the narrowed JDK whitelist of the registry (MS-CA §8.1:
 * crypto is computed by an adapter). Test source only, so it never reaches the production class set
 * the real rule checks.
 */
public final class SuiteJdkFixture {

  private SuiteJdkFixture() {}

  /** A real call into {@code MessageDigest}. */
  public static byte[] hash(byte[] data) throws NoSuchAlgorithmException {
    return MessageDigest.getInstance("SHA-256").digest(data);
  }

  public static int utilRandom() {
    return new Random().nextInt();
  }

  public static long randomGenerator() {
    return RandomGenerator.getDefault().nextLong();
  }

  public static byte[] readFile(Path path) throws IOException {
    return Files.readAllBytes(path);
  }

  /** A real use of {@code java.lang.reflect.Method}. */
  public static String firstMethodName() {
    Method[] methods = SuiteJdkFixture.class.getDeclaredMethods();
    return methods.length == 0 ? "" : methods[0].getName();
  }
}
