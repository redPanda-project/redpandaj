package im.redpanda.transport;

import im.redpanda.crypto.provider.bc.BcAlgorithmProvider;
import im.redpanda.identity.crypt.CryptoUtils;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import javax.crypto.spec.SecretKeySpec;
import org.bouncycastle.util.encoders.Hex;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest}: a {@code transport} class that
 * reaches for the crypto libraries, its own randomness and hashing, {@code CryptoUtils} and an
 * adapter instead of going through the crypto ports — one method per forbidden dependency. Test
 * source only, so it never reaches the production class set the real rule checks.
 */
public final class TransportCryptoLibraryFixture {

  private TransportCryptoLibraryFixture() {}

  public static int secureRandom() {
    return new SecureRandom().nextInt();
  }

  public static int messageDigest() throws NoSuchAlgorithmException {
    return MessageDigest.getInstance("SHA-256").getDigestLength();
  }

  public static String javaxCrypto() {
    return new SecretKeySpec(new byte[32], "AES").getAlgorithm();
  }

  public static String bouncyCastle() {
    return Hex.toHexString(new byte[1]);
  }

  public static int cryptoUtils() {
    return CryptoUtils.countLeadingZeroBits(new byte[1]);
  }

  public static String adapter() {
    return new BcAlgorithmProvider().toString();
  }
}
