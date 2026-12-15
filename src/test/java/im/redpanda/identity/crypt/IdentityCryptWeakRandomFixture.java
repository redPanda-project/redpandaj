package im.redpanda.identity.crypt;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.Random;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest} (review round 1 pass 2, J7r-5): an
 * {@code identity.crypt} class that keeps to {@code new SecureRandom()} and the one-argument {@code
 * MessageDigest.getInstance} and still weakens both — an anonymous {@code SecureRandom} that hands
 * out zeros, a seeded one, {@code java.util.Random}, {@code Math.random}, a {@code MessageDigest}
 * of its own and MD5 outside {@code Sha256Hash}/{@code Utils}; and (pass 3, finding 7) randomness
 * without a random class: {@code Collections.shuffle(List)}, the clock, identity hashes. Test
 * source only, so it never reaches the production class set.
 */
public final class IdentityCryptWeakRandomFixture {

  private IdentityCryptWeakRandomFixture() {}

  public static SecureRandom zeros() {
    return new SecureRandom() {
      @Override
      public void nextBytes(byte[] bytes) {
        java.util.Arrays.fill(bytes, (byte) 0);
      }
    };
  }

  public static SecureRandom seeded() {
    SecureRandom random = new SecureRandom();
    random.setSeed(new byte[8]);
    return random;
  }

  public static int utilRandom() {
    return new Random(42).nextInt();
  }

  public static double mathRandom() {
    return Math.random();
  }

  public static void shuffle(java.util.List<byte[]> keys) {
    java.util.Collections.shuffle(keys);
  }

  public static long clock() {
    return System.nanoTime() ^ System.identityHashCode(keys());
  }

  public static int objectHash() {
    return new Object().hashCode();
  }

  private static Object keys() {
    return new Object();
  }

  /** The algorithm name is a string: ArchUnit sees MessageDigest.getInstance, not "MD5". */
  public static MessageDigest md5() throws NoSuchAlgorithmException {
    return MessageDigest.getInstance("MD5");
  }

  /** A digest of its own. */
  public static final class OwnDigest extends MessageDigest {
    public OwnDigest() {
      super("own");
    }

    @Override
    protected void engineUpdate(byte input) {}

    @Override
    protected void engineUpdate(byte[] input, int offset, int len) {}

    @Override
    protected byte[] engineDigest() {
      return new byte[32];
    }

    @Override
    protected void engineReset() {}
  }
}
