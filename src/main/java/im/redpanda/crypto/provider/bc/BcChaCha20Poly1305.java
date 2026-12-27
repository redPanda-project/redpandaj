package im.redpanda.crypto.provider.bc;

import im.redpanda.crypto.Aead;
import im.redpanda.crypto.AeadAuthenticationException;
import im.redpanda.crypto.AlgId;
import java.security.GeneralSecurityException;
import java.security.InvalidAlgorithmParameterException;
import java.security.InvalidKeyException;
import javax.crypto.AEADBadTagException;
import javax.crypto.Cipher;
import javax.crypto.spec.IvParameterSpec;
import javax.crypto.spec.SecretKeySpec;

/**
 * ChaCha20-Poly1305 (RFC 8439 §2.8) with a 96-bit nonce and a 128-bit tag, AlgId {@code 0x0302}.
 *
 * <p>Runs through the JCA with the default provider lookup, {@code
 * Cipher.getInstance("ChaCha20-Poly1305")}, like {@link BcAes256Gcm}. No provider is named on
 * purpose: Bouncy Castle is registered behind the JDK providers, so this resolves to the JDK's
 * implementation.
 *
 * <p>A {@link Cipher} is not thread-safe, so each call gets its own instance; a fresh instance is
 * also what keeps the JDK's check against reusing a key and nonce on one instance out of the way.
 */
final class BcChaCha20Poly1305 implements Aead {

  static final AlgId ALG_ID = AlgId.of(0x0302);

  private static final String TRANSFORMATION = "ChaCha20-Poly1305";
  private static final int KEY_LENGTH = 32;
  private static final int NONCE_LENGTH = 12;
  private static final int TAG_LENGTH = 16;

  @Override
  public AlgId algId() {
    return ALG_ID;
  }

  @Override
  public int keyLength() {
    return KEY_LENGTH;
  }

  @Override
  public int nonceLength() {
    return NONCE_LENGTH;
  }

  @Override
  public int tagLength() {
    return TAG_LENGTH;
  }

  @Override
  public byte[] seal(byte[] key, byte[] nonce, byte[] plaintext, byte[] aad)
      throws GeneralSecurityException {
    return cipher(Cipher.ENCRYPT_MODE, key, nonce, aad).doFinal(plaintext);
  }

  @Override
  public byte[] open(byte[] key, byte[] nonce, byte[] ciphertextAndTag, byte[] aad)
      throws GeneralSecurityException {
    Cipher cipher = cipher(Cipher.DECRYPT_MODE, key, nonce, aad);
    try {
      return cipher.doFinal(ciphertextAndTag);
    } catch (AEADBadTagException e) {
      throw new AeadAuthenticationException("ChaCha20-Poly1305 authentication failed", e);
    }
  }

  private static Cipher cipher(int mode, byte[] key, byte[] nonce, byte[] aad)
      throws GeneralSecurityException {
    // The JDK checks both lengths too; checking here keeps the port's exception types and messages
    // independent of the provider the lookup happens to find.
    if (key == null || key.length != KEY_LENGTH) {
      throw new InvalidKeyException(
          "ChaCha20-Poly1305 key must be exactly " + KEY_LENGTH + " bytes");
    }
    if (nonce == null || nonce.length != NONCE_LENGTH) {
      throw new InvalidAlgorithmParameterException(
          "ChaCha20-Poly1305 nonce must be exactly " + NONCE_LENGTH + " bytes");
    }
    Cipher cipher = Cipher.getInstance(TRANSFORMATION);
    cipher.init(mode, new SecretKeySpec(key, "ChaCha20"), new IvParameterSpec(nonce));
    if (aad != null) {
      cipher.updateAAD(aad);
    }
    return cipher;
  }
}
