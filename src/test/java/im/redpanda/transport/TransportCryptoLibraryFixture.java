package im.redpanda.transport;

import im.redpanda.crypto.provider.bc.BcAlgorithmProvider;
import java.security.GeneralSecurityException;
import java.security.InvalidKeyException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import javax.crypto.spec.SecretKeySpec;
import org.bouncycastle.util.encoders.Hex;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest}: a {@code transport} class that
 * reaches for the crypto libraries, for randomness and hashing of its own and for an adapter
 * instead of going through the crypto ports — one method per forbidden dependency, plus one that
 * only does what is allowed. Test source only, so it never reaches the production class set the
 * real rules check.
 */
public final class TransportCryptoLibraryFixture {

  private TransportCryptoLibraryFixture() {}

  public static int secureRandom() {
    return new SecureRandom().nextInt();
  }

  public static int messageDigest() throws NoSuchAlgorithmException {
    return MessageDigest.getInstance("SHA-256").getDigestLength();
  }

  /** By fully qualified name only, as {@code Security.addProvider} was written before TD320. */
  public static int jcaProviders() {
    return java.security.Security.getProviders().length;
  }

  public static String javaxCrypto() {
    return new SecretKeySpec(new byte[32], "AES").getAlgorithm();
  }

  public static String bouncyCastle() {
    return Hex.toHexString(new byte[1]);
  }

  /** By fully qualified name only: no import gives this one away. */
  public static int bouncyCastleByFullName() {
    return org.bouncycastle.util.Arrays.hashCode(new byte[1]);
  }

  public static String adapter() {
    return new BcAlgorithmProvider().toString();
  }

  /** Allowed: the exception types of {@code java.security} are what the ports throw. */
  public static void exceptionsAreFine(boolean fail) throws GeneralSecurityException {
    try {
      if (fail) {
        throw new InvalidKeyException("test");
      }
    } catch (InvalidKeyException e) {
      throw new GeneralSecurityException(e);
    }
  }
}
