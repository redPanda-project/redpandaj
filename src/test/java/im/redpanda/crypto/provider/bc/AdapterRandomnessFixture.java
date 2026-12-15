package im.redpanda.crypto.provider.bc;

import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.security.Security;
import java.util.Arrays;
import org.bouncycastle.crypto.CryptoServicesRegistrar;
import org.bouncycastle.crypto.prng.ThreadedSeedGenerator;
import org.bouncycastle.jce.provider.BouncyCastleProvider;
import org.bouncycastle.util.Properties;
import org.bouncycastle.util.test.FixedSecureRandom;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest} (review round 1 pass 2, 01-1): a
 * class in the adapter package that makes predictable randomness or changes the process-wide JCA
 * and BouncyCastle setup with nothing but {@code java.security} and BouncyCastle — everything the
 * review got past the package wildcards. Test source only; only {@link #zeros()} is ever run, to
 * get at the class of its anonymous subclass.
 */
public final class AdapterRandomnessFixture {

  private AdapterRandomnessFixture() {}

  /**
   * The classic: a seeded SHA1PRNG is fully deterministic. The seed is a parameter so that static
   * analysis does not report this never-run offender as a predictable seed; the rule only looks at
   * the call.
   */
  public static byte[] sha1prng(long seed) throws GeneralSecurityException {
    SecureRandom random = SecureRandom.getInstance("SHA1PRNG");
    random.setSeed(seed);
    byte[] key = new byte[32];
    random.nextBytes(key);
    return key;
  }

  /** The seeding constructor, another instance than the default, and a reseed. */
  public static SecureRandom seeded() throws GeneralSecurityException {
    SecureRandom seeded = new SecureRandom(new byte[] {42});
    seeded.reseed();
    return SecureRandom.getInstanceStrong();
  }

  /** An anonymous subclass that hands out zeros; the default constructor alone looks harmless. */
  public static SecureRandom zeros() {
    return new SecureRandom() {
      @Override
      public void nextBytes(byte[] bytes) {
        Arrays.fill(bytes, (byte) 0);
      }
    };
  }

  /** A named subclass, and one of {@code MessageDigest}. */
  public static final class Zero extends SecureRandom {

    @Override
    public void nextBytes(byte[] bytes) {
      Arrays.fill(bytes, (byte) 0);
    }
  }

  /** A digest that is not one. */
  public static final class NoDigest extends MessageDigest {

    public NoDigest() {
      super("SHA-256");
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

  /** BouncyCastle's randomness: a fixed one, a thread-starting seed generator, the global one. */
  public static byte[] bouncyCastleRandomness() {
    FixedSecureRandom fixed = new FixedSecureRandom(new byte[32]);
    CryptoServicesRegistrar.setSecureRandom(fixed);
    byte[] seed = new ThreadedSeedGenerator().generateSeed(32, true);
    return Properties.isOverrideSet("org.bouncycastle.x509.allow_absent_equiv_NULL") ? seed : null;
  }

  /** The process-wide JCA setup, and a provider installed outside BcProviderRegistration. */
  public static void processWideSetup() {
    Security.setProperty("securerandom.source", "file:/dev/zero");
    Security.removeProvider("SUN");
    Security.addProvider(new BouncyCastleProvider());
  }

  /** The default instance outside BcSecureRandom. */
  public static SecureRandom secondSource() {
    return new SecureRandom();
  }

  /** Allowed: drawing from a {@code SecureRandom} handed in. */
  public static byte[] allowedDraw(SecureRandom random) {
    byte[] key = new byte[32];
    random.nextBytes(key);
    return key;
  }
}
