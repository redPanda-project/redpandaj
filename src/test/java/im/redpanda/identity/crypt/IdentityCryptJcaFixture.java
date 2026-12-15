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
 * Hashing and randomness are its two allowances, with the default provider and randomness by {@code
 * new SecureRandom()} only; a JCA provider, a provider named by a string, another way to a {@code
 * SecureRandom} and a signature of its own are not. Test source only, so it never reaches the
 * production class set the real rules check.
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

  /** PLAN §2.8: randomness by {@code new SecureRandom()} only — not the strong instance, */
  public static SecureRandom strongRandom() throws NoSuchAlgorithmException {
    return SecureRandom.getInstanceStrong();
  }

  /** not one by algorithm name, */
  public static SecureRandom drbgRandom() throws NoSuchAlgorithmException {
    return SecureRandom.getInstance("DRBG");
  }

  /** and not a seeded one. */
  public static SecureRandom seededRandom(byte[] seed) {
    return new SecureRandom(seed);
  }

  public static int allowedRandom() {
    return new SecureRandom().nextInt();
  }
}
