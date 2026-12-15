package im.redpanda.crypto.provider.bc;

import java.io.IOException;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.util.Random;
import java.util.SplittableRandom;
import java.util.concurrent.ThreadLocalRandom;
import java.util.logging.Logger;
import java.util.prefs.Preferences;
import java.util.random.RandomGenerator;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest}: a class in the adapter package
 * {@code im.redpanda.crypto.provider.bc} that makes key material with a randomness other than
 * {@link SecureRandom} and reaches the environment (files, sockets, logging, preferences). {@code
 * SecureRandom} is on the adapters' class list, so its use here must not be reported by the
 * dependency table. Test source only, never run.
 */
public final class AdapterJdkFixture {

  private AdapterJdkFixture() {}

  /** Key material from weak randomness next to the one allowed source. */
  public static byte[] seed() {
    byte[] seed = new byte[32];
    new SecureRandom().nextBytes(seed);
    new Random(42).nextBytes(seed);
    seed[0] ^= (byte) ThreadLocalRandom.current().nextInt();
    seed[1] ^= (byte) new SplittableRandom().nextInt();
    seed[2] ^= (byte) RandomGenerator.getDefault().nextInt();
    return seed;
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
}
