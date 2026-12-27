package im.redpanda.crypto.suite;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.Kdf;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/**
 * Test-only KDF for the fake suite {@code 0xFF01}: HKDF over SHA-384 (RFC 5869) under a test AlgId.
 * Its hash is 48 bytes long, unlike the 32 and 64 bytes of the KDFs the standard registry ships.
 */
final class FakeKdf implements Kdf {

  static final AlgId ALG_ID = AlgId.of(0xFF41);

  private static final int HASH_LENGTH = 48;
  private static final int MAX_EXPAND_LENGTH = 255 * HASH_LENGTH;

  @Override
  public AlgId algId() {
    return ALG_ID;
  }

  @Override
  public int hashLength() {
    return HASH_LENGTH;
  }

  @Override
  public int maxExpandLength() {
    return MAX_EXPAND_LENGTH;
  }

  @Override
  public byte[] extract(byte[] salt, byte[] ikm) {
    byte[] key = salt == null || salt.length == 0 ? new byte[HASH_LENGTH] : salt;
    return hmac(key, ikm);
  }

  @Override
  public byte[] expand(byte[] prk, byte[] info, int length) {
    if (length < 0 || length > MAX_EXPAND_LENGTH) {
      throw new IllegalArgumentException("fake KDF cannot expand to " + length + " bytes");
    }
    byte[] context = info == null ? new byte[0] : info;
    byte[] out = new byte[length];
    byte[] previous = new byte[0];
    for (int offset = 0, counter = 1; offset < length; offset += HASH_LENGTH, counter++) {
      previous = hmac(prk, previous, context, new byte[] {(byte) counter});
      System.arraycopy(previous, 0, out, offset, Math.min(HASH_LENGTH, length - offset));
    }
    return out;
  }

  @Override
  public byte[] hash(byte[] data) {
    try {
      return MessageDigest.getInstance("SHA-384").digest(data);
    } catch (GeneralSecurityException e) {
      throw new IllegalStateException(e);
    }
  }

  private static byte[] hmac(byte[] key, byte[]... parts) {
    try {
      Mac mac = Mac.getInstance("HmacSHA384");
      mac.init(new SecretKeySpec(key, "HmacSHA384"));
      for (byte[] part : parts) {
        mac.update(part);
      }
      return mac.doFinal();
    } catch (GeneralSecurityException e) {
      throw new IllegalStateException(e);
    }
  }
}
