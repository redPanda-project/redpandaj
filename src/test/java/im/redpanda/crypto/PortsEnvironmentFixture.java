package im.redpanda.crypto;

import java.io.IOException;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.SplittableRandom;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.logging.Logger;
import java.util.prefs.Preferences;
import java.util.random.RandomGenerator;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest}: a class in the ports package
 * {@code im.redpanda.crypto} that makes randomness without {@code SecureRandom}, reaches the
 * environment (files, sockets, logging, preferences, system properties, the process) and reflects —
 * all plain JDK that a package wildcard in the JDK whitelist would let through. Test source only,
 * so it never reaches the production class set the real rule checks; none of it is ever run.
 */
public final class PortsEnvironmentFixture {

  private PortsEnvironmentFixture() {}

  /** Weak randomness in six spellings. */
  public static long weakRandomness(byte[] seed, List<byte[]> keys) {
    new Random(42).nextBytes(seed);
    Collections.shuffle(keys);
    return ThreadLocalRandom.current().nextLong()
        + new SplittableRandom().nextLong()
        + RandomGenerator.of("SecureRandom").nextLong()
        + UUID.randomUUID().getLeastSignificantBits()
        + (long) Math.random();
  }

  /** Files, sockets, logging, preferences. */
  public static void environment(byte[] key) throws IOException {
    Files.write(Path.of("key.bin"), key);
    try (Socket socket = new Socket("localhost", 1)) {
      socket.getOutputStream().write(key);
    }
    Logger.getLogger("crypto").info("key written");
    Preferences.userRoot().putByteArray("key", key);
  }

  /** System properties, the environment, the process, threads. */
  public static String process(Runnable task) {
    System.setProperty("crypto.weak", "true");
    new Thread(task).start();
    if (Integer.getInteger("crypto.rounds", 1) > 1) {
      System.exit(1);
    }
    return System.getProperty("crypto.provider") + System.getenv("CRYPTO");
  }

  /** Key material on stderr through an allowed exception type. */
  public static void printKey(String hexKey) {
    new IllegalStateException(hexKey).printStackTrace();
  }

  /** Reflection without naming {@code java.lang.reflect}. */
  @SuppressWarnings("deprecation")
  public static Object reflect() throws ReflectiveOperationException {
    Class<?> adapter = Class.forName("im.redpanda.crypto.provider.bc.BcX25519");
    Object instance = adapter.newInstance();
    ClassLoader.getSystemClassLoader().loadClass("org.bouncycastle.crypto.digests.SHA256Digest");
    return adapter.getDeclaredMethods().length + instance.toString();
  }
}
