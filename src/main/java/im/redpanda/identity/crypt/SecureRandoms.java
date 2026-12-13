package im.redpanda.identity.crypt;

import java.security.SecureRandom;
import java.util.Random;

/**
 * The node's one source of cryptographically strong randomness outside the crypto adapters (MS-CA
 * §8.1: {@code java.security.SecureRandom} lives only in {@code crypto.provider.bc} and here).
 *
 * <p>Every method draws from one shared, thread-safe generator at the moment of the call — nothing
 * is drawn ahead of time or buffered, so a caller that switches from its own {@code SecureRandom}
 * to this class draws the same amounts at the same moments as before. The generator is a plain
 * {@code new SecureRandom()} (the platform default), deliberately not {@code getInstanceStrong()}
 * or a named algorithm.
 *
 * <p>Callers that need a {@link Random} object (a field other classes read, an argument such as the
 * one of {@code Collections.shuffle}) use {@link #asRandom()}; its static type is {@code Random},
 * so their class files do not mention {@code SecureRandom}.
 */
public final class SecureRandoms {

  private static final SecureRandom RANDOM = new SecureRandom();

  private SecureRandoms() {}

  /** Fills the array with random bytes, like {@link SecureRandom#nextBytes(byte[])}. */
  public static void nextBytes(byte[] bytes) {
    RANDOM.nextBytes(bytes);
  }

  /** A new array of {@code length} random bytes (one {@link #nextBytes} draw). */
  public static byte[] randomBytes(int length) {
    byte[] bytes = new byte[length];
    RANDOM.nextBytes(bytes);
    return bytes;
  }

  /** Like {@link Random#nextInt()}. */
  public static int nextInt() {
    return RANDOM.nextInt();
  }

  /** Like {@link Random#nextInt(int)}: uniform in {@code [0, bound)}. */
  public static int nextInt(int bound) {
    return RANDOM.nextInt(bound);
  }

  /** Like {@link Random#nextLong()}. */
  public static long nextLong() {
    return RANDOM.nextLong();
  }

  /** Like {@link Random#nextLong(long)}: uniform in {@code [0, bound)}. */
  public static long nextLong(long bound) {
    return RANDOM.nextLong(bound);
  }

  /**
   * The shared generator behind the {@link Random} API, for callers that must pass a {@code Random}
   * on or keep one in a field. It is the same generator the static methods draw from.
   */
  public static Random asRandom() {
    return RANDOM;
  }
}
