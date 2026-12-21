package im.redpanda.crypto.provider.bc;

import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.security.Security;
import org.bouncycastle.crypto.params.X25519PrivateKeyParameters;
import org.bouncycastle.util.test.FixedSecureRandom;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest} (review round 1 pass 2, finding
 * 3): an adapter that makes X25519 keys from four weak {@code SecureRandom}s — BouncyCastle's
 * {@code FixedSecureRandom}, {@code SHA1PRNG} with a fixed seed, the seeding constructor and an
 * anonymous subclass with an empty {@code nextBytes} — and moves BouncyCastle in front of the JDK
 * providers. What the real adapters do, {@code new SecureRandom()} into the key, must pass. Test
 * source only, never run.
 */
public final class AdapterWeakRandomFixture {

  private AdapterWeakRandomFixture() {}

  public static X25519PrivateKeyParameters fixed() {
    return new X25519PrivateKeyParameters(new FixedSecureRandom(new byte[64]));
  }

  public static X25519PrivateKeyParameters sha1Prng() throws NoSuchAlgorithmException {
    SecureRandom random = SecureRandom.getInstance("SHA1PRNG");
    random.setSeed(42L);
    return new X25519PrivateKeyParameters(random);
  }

  public static X25519PrivateKeyParameters seeded() {
    return new X25519PrivateKeyParameters(new SecureRandom(new byte[8]));
  }

  public static X25519PrivateKeyParameters subclass() {
    return new X25519PrivateKeyParameters(
        new SecureRandom() {
          @Override
          public void nextBytes(byte[] bytes) {}
        });
  }

  /** BouncyCastle first: every MessageDigest and SecureRandom of identity.crypt would be BC's. */
  public static void providerFirst() {
    Security.insertProviderAt(Security.getProvider("BC"), 1);
  }

  /** Allowed: the default instance, as BcSecureRandom makes it. */
  public static X25519PrivateKeyParameters allowedDefault() {
    return new X25519PrivateKeyParameters(new SecureRandom());
  }
}
