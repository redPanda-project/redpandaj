package im.redpanda.crypto.provider.bc;

import im.redpanda.crypto.Aead;
import im.redpanda.crypto.AeadAuthenticationException;
import im.redpanda.crypto.AlgId;
import java.security.GeneralSecurityException;
import java.security.InvalidAlgorithmParameterException;
import java.security.InvalidKeyException;
import javax.crypto.AEADBadTagException;
import javax.crypto.Cipher;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;

/**
 * AES-256-GCM with a 96-bit nonce and a 128-bit tag, AlgId {@code 0x0301}.
 *
 * <p>Runs through the JCA with the default provider lookup, {@code
 * Cipher.getInstance("AES/GCM/NoPadding")} — the very call the node has always used. No provider is
 * named on purpose: Bouncy Castle is registered behind the JDK providers, so this resolves to the
 * JDK's (hardware-accelerated) implementation.
 *
 * <p>A {@link Cipher} is not thread-safe, so each call gets its own instance.
 */
final class BcAes256Gcm implements Aead {

  static final AlgId ALG_ID = AlgId.of(0x0301);

  private static final String TRANSFORMATION = "AES/GCM/NoPadding";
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
      throw new AeadAuthenticationException("AES-256-GCM authentication failed", e);
    }
  }

  private static Cipher cipher(int mode, byte[] key, byte[] nonce, byte[] aad)
      throws GeneralSecurityException {
    // Without these two checks the JCA would silently run AES-128/192 or a non-96-bit nonce.
    if (key == null || key.length != KEY_LENGTH) {
      throw new InvalidKeyException("AES-256-GCM key must be exactly " + KEY_LENGTH + " bytes");
    }
    if (nonce == null || nonce.length != NONCE_LENGTH) {
      throw new InvalidAlgorithmParameterException(
          "AES-256-GCM nonce must be exactly " + NONCE_LENGTH + " bytes");
    }
    Cipher cipher = Cipher.getInstance(TRANSFORMATION);
    cipher.init(mode, new SecretKeySpec(key, "AES"), new GCMParameterSpec(TAG_LENGTH * 8, nonce));
    if (aad != null) {
      cipher.updateAAD(aad);
    }
    return cipher;
  }
}
