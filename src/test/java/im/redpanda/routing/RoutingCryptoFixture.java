package im.redpanda.routing;

import im.redpanda.crypto.provider.bc.BcAlgorithmProvider;
import im.redpanda.identity.NodeId;
import im.redpanda.identity.crypt.CryptoUtils;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import javax.crypto.Cipher;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest}: a {@code routing} class that
 * reaches past the crypto ports in every way the rule {@code contextUsesCryptoOnlyThroughPorts}
 * forbids. Test source only, so it never reaches the production class set the real rule checks.
 */
@SuppressWarnings("deprecation")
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

  /** Both BouncyCastle bridges of {@code NodeId}, and with them BouncyCastle types. */
  public static byte[] legacyAgreement(NodeId own, NodeId peer) throws Exception {
    return CryptoUtils.x25519(own.getEncryptionKey(), peer.getEncryptionPubKey());
  }

  public static String adapter() {
    return new BcAlgorithmProvider().toString();
  }
}
