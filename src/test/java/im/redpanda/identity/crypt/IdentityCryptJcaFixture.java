package im.redpanda.identity.crypt;

import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.Provider;
import java.security.SecureRandom;
import java.security.Security;
import java.security.Signature;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest}: an {@code identity.crypt} class
 * that takes more of {@code java.security} than SPEC-crypto-agility §8.1 gives this package.
 * Hashing and randomness are its two allowances, with the default provider; a JCA provider, a
 * provider named by a string and a signature of its own are not. Test source only, so it never
 * reaches the production class set the real rules check.
 */
public final class IdentityCryptJcaFixture {

  private IdentityCryptJcaFixture() {}

  public static void ownProvider(Provider provider) {
    Security.addProvider(provider);
  }

  public static Signature ownSignature() throws GeneralSecurityException {
    return Signature.getInstance("Ed25519");
  }

  public static MessageDigest allowedDigest() throws NoSuchAlgorithmException {
    return MessageDigest.getInstance("SHA-256");
  }

  /** The adapters' BouncyCastle by its provider name. */
  public static MessageDigest digestByProviderName() throws GeneralSecurityException {
    return MessageDigest.getInstance("SHA-256", "BC");
  }

  public static SecureRandom randomByProviderName() throws GeneralSecurityException {
    return SecureRandom.getInstance("DEFAULT", "BC");
  }

  public static int allowedRandom() {
    return new SecureRandom().nextInt();
  }
}
