package im.redpanda.crypto.provider.bc;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.Digest;
import org.bouncycastle.crypto.digests.SHA256Digest;

/** SHA-256 (FIPS 180-4), AlgId {@code 0x0501}; a fixed-purpose hash (SPEC-crypto-agility §8.2). */
final class BcSha256 implements Digest {

  static final AlgId ALG_ID = AlgId.of(0x0501);

  private static final int LENGTH = 32;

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
    SHA256Digest digest = new SHA256Digest();
    digest.update(data, 0, data.length);
    byte[] out = new byte[LENGTH];
    digest.doFinal(out, 0);
    return out;
  }
}
