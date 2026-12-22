package im.redpanda.crypto.provider.bc;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.Kdf;
import org.bouncycastle.crypto.digests.SHA512Digest;
import org.bouncycastle.crypto.generators.HKDFBytesGenerator;
import org.bouncycastle.crypto.params.HKDFParameters;

/** HKDF (RFC 5869) with SHA-512, AlgId {@code 0x0402}; the hash of the suite is SHA-512. */
final class BcHkdfSha512 implements Kdf {

  static final AlgId ALG_ID = AlgId.of(0x0402);

  private static final int HASH_LENGTH = 64;

  /** RFC 5869 §2.3: at most 255 blocks of output. */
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
    // RFC 5869 §2.2: a salt that is not provided is HashLen zero bytes. Bouncy Castle does that for
    // a null salt; an empty one is mapped to null here so both spellings are the same.
    byte[] effectiveSalt = salt == null || salt.length == 0 ? null : salt;
    return new HKDFBytesGenerator(new SHA512Digest()).extractPRK(effectiveSalt, ikm);
  }

  @Override
  public byte[] expand(byte[] prk, byte[] info, int length) {
    if (length < 0 || length > MAX_EXPAND_LENGTH) {
      throw new IllegalArgumentException(
          "HKDF-SHA-512 expands to at most " + MAX_EXPAND_LENGTH + " bytes, requested " + length);
    }
    HKDFBytesGenerator hkdf = new HKDFBytesGenerator(new SHA512Digest());
    hkdf.init(HKDFParameters.skipExtractParameters(prk, info));
    byte[] out = new byte[length];
    hkdf.generateBytes(out, 0, length);
    return out;
  }

  @Override
  public byte[] hash(byte[] data) {
    SHA512Digest digest = new SHA512Digest();
    digest.update(data, 0, data.length);
    byte[] out = new byte[HASH_LENGTH];
    digest.doFinal(out, 0);
    return out;
  }
}
