package im.redpanda.crypto.provider.bc;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.Digest;
import org.bouncycastle.crypto.digests.SHA512Digest;

/** SHA-512 (FIPS 180-4), AlgId {@code 0x0502}; a fixed-purpose hash (SPEC-crypto-agility §8.2). */
final class BcSha512 implements Digest {

  static final AlgId ALG_ID = AlgId.of(0x0502);

  private static final int LENGTH = 64;

  @Override
  public AlgId algId() {
    return ALG_ID;
  }

  @Override
  public int length() {
    return LENGTH;
  }

  @Override
  public byte[] hash(byte[] data) {
    SHA512Digest digest = new SHA512Digest();
    digest.update(data, 0, data.length);
    byte[] out = new byte[LENGTH];
    digest.doFinal(out, 0);
    return out;
  }
}
