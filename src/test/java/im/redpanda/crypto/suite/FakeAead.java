package im.redpanda.crypto.suite;

import im.redpanda.crypto.Aead;
import im.redpanda.crypto.AeadAuthenticationException;
import im.redpanda.crypto.AlgId;
import java.nio.ByteBuffer;
import java.security.GeneralSecurityException;
import java.security.InvalidAlgorithmParameterException;
import java.security.InvalidKeyException;
import java.security.MessageDigest;
import java.util.Arrays;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/**
 * Test-only AEAD for the fake suite {@code 0xFF01}: an HMAC-SHA-256 key stream with an HMAC-SHA-256
 * tag. <b>Not a vetted construction and never for production</b> — it exists to satisfy the {@link
 * Aead} contract with lengths that differ from AES-GCM in every position (key 40, nonce 8, tag 20),
 * so that a codec or a conformance run that hard-codes 32/12/16 fails on the fake suite.
 */
final class FakeAead implements Aead {

  static final AlgId ALG_ID = AlgId.of(0xFF31);

  private static final int KEY_LENGTH = 40;
  private static final int NONCE_LENGTH = 8;
  private static final int TAG_LENGTH = 20;
  private static final int BLOCK = 32;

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
    check(key, nonce);
    byte[] ciphertext = xorKeyStream(key, nonce, plaintext);
    byte[] out = Arrays.copyOf(ciphertext, ciphertext.length + TAG_LENGTH);
    System.arraycopy(tag(key, nonce, aad, ciphertext), 0, out, ciphertext.length, TAG_LENGTH);
    return out;
  }

  @Override
  public byte[] open(byte[] key, byte[] nonce, byte[] ciphertextAndTag, byte[] aad)
      throws GeneralSecurityException {
    check(key, nonce);
    if (ciphertextAndTag.length < TAG_LENGTH) {
      throw new AeadAuthenticationException("input shorter than the tag");
    }
    int length = ciphertextAndTag.length - TAG_LENGTH;
    byte[] ciphertext = Arrays.copyOf(ciphertextAndTag, length);
    byte[] tag = Arrays.copyOfRange(ciphertextAndTag, length, ciphertextAndTag.length);
    if (!MessageDigest.isEqual(tag, tag(key, nonce, aad, ciphertext))) {
      throw new AeadAuthenticationException("tag mismatch");
    }
    return xorKeyStream(key, nonce, ciphertext);
  }

  private static void check(byte[] key, byte[] nonce) throws GeneralSecurityException {
    if (key == null || key.length != KEY_LENGTH) {
      throw new InvalidKeyException("fake AEAD key must be " + KEY_LENGTH + " bytes");
    }
    if (nonce == null || nonce.length != NONCE_LENGTH) {
      throw new InvalidAlgorithmParameterException(
          "fake AEAD nonce must be " + NONCE_LENGTH + " bytes");
    }
  }

  private static byte[] xorKeyStream(byte[] key, byte[] nonce, byte[] input)
      throws GeneralSecurityException {
    byte[] out = new byte[input.length];
    for (int offset = 0, counter = 0; offset < input.length; offset += BLOCK, counter++) {
      byte[] block = hmac(key, (byte) 0x01, nonce, ByteBuffer.allocate(4).putInt(counter).array());
      for (int i = 0; i < BLOCK && offset + i < input.length; i++) {
        out[offset + i] = (byte) (input[offset + i] ^ block[i]);
      }
    }
    return out;
  }

  private static byte[] tag(byte[] key, byte[] nonce, byte[] aad, byte[] ciphertext)
      throws GeneralSecurityException {
    byte[] associated = aad == null ? new byte[0] : aad;
    byte[] aadLength = ByteBuffer.allocate(4).putInt(associated.length).array();
    return Arrays.copyOf(
        hmac(key, (byte) 0x02, nonce, aadLength, associated, ciphertext), TAG_LENGTH);
  }

  private static byte[] hmac(byte[] key, byte domain, byte[]... parts)
      throws GeneralSecurityException {
    Mac mac = Mac.getInstance("HmacSHA256");
    mac.init(new SecretKeySpec(key, "HmacSHA256"));
    mac.update(domain);
    for (byte[] part : parts) {
      mac.update(part);
    }
    return mac.doFinal();
  }
}
