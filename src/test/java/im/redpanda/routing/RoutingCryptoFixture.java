package im.redpanda.routing;

import im.redpanda.crypto.provider.bc.BcAlgorithmProvider;
import im.redpanda.crypto.suite.OnionSuite;
import im.redpanda.crypto.suite.Protocol23Suites;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import javax.crypto.Cipher;
import org.bouncycastle.crypto.params.X25519PublicKeyParameters;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest}: a {@code routing} class that
 * reaches past the crypto ports — libraries, randomness and hashing of its own, an adapter — and
 * that picks its suite itself although it is not one of the pinned entry points. Test source only,
 * so it never reaches the production class set the real rules check.
 */
public final class RoutingCryptoFixture {

  private RoutingCryptoFixture() {}

  public static int ownRandom() {
    return new SecureRandom().nextInt();
  }

  public static byte[] ownDigest(byte[] data) throws NoSuchAlgorithmException {
    return MessageDigest.getInstance("SHA-256").digest(data);
  }

  public static String ownCipher() throws Exception {
    return Cipher.getInstance("AES/GCM/NoPadding").getAlgorithm();
  }

  /** A library key object, as the deleted BouncyCastle views of {@code NodeId} handed out. */
  public static byte[] libraryKey(byte[] encoded) {
    return new X25519PublicKeyParameters(encoded, 0).getEncoded();
  }

  public static String adapter() {
    return new BcAlgorithmProvider().toString();
  }

  /** A codec that looks up the suite itself instead of receiving it as a parameter. */
  public static OnionSuite suiteOfItsOwn() {
    return Protocol23Suites.onion();
  }
}
