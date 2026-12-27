package im.redpanda.crypto.suite;

import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.logging.Logger;
import java.util.prefs.Preferences;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest} (review round 1 pass 2, J7r-3): a
 * {@code crypto.suite} class that uses the JDK in ways that are not pure — a nonce from {@code
 * Math.random()}, {@code SecureRandom} output behind {@code UUID.randomUUID()}, a shuffle with a
 * hidden {@code Random}, key bytes into {@code java.util.logging} and {@code java.util.prefs}, the
 * suite id into a system property that transport branches on, the environment, a thread and a
 * process. Test source only, so it never reaches the production class set.
 */
public final class SuiteImpureJdkFixture {

  private SuiteImpureJdkFixture() {}

  public static long mathRandomNonce() {
    return (long) (Math.random() * Long.MAX_VALUE);
  }

  public static String uuidRandom() {
    return UUID.randomUUID().toString();
  }

  public static void shuffle(List<String> rows) {
    Collections.shuffle(rows);
  }

  public static void logKey(byte[] key) {
    Logger.getLogger("suite").info(java.util.Arrays.toString(key));
  }

  public static void persistKey(byte[] key) {
    Preferences.userRoot().putByteArray("k", key);
  }

  public static void publishSuite(String id) {
    System.setProperty("rp.linkSuite", id);
  }

  public static String environment() {
    return System.getenv("RP_SUITE");
  }

  public static void thread(Runnable work) {
    new Thread(work).start();
  }

  public static Process process() throws java.io.IOException {
    return new ProcessBuilder("openssl").start();
  }

  /** Allowed: the pure part of Collections. */
  public static List<String> allowedUnmodifiable(List<String> rows) {
    return Collections.unmodifiableList(rows);
  }
}
