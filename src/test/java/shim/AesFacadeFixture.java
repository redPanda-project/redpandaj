package shim;

import java.security.GeneralSecurityException;
import javax.crypto.Cipher;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest}: a facade around {@code
 * javax.crypto} in a root package of its own, outside {@code im.redpanda}. A scan by package name
 * would never see such a class. Test source only, so it never reaches the production class set the
 * real rules check.
 */
public final class AesFacadeFixture {

  private AesFacadeFixture() {}

  public static byte[] encrypt(byte[] plaintext) throws GeneralSecurityException {
    return Cipher.getInstance("AES/GCM/NoPadding").doFinal(plaintext);
  }
}
