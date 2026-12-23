package im.redpanda.crypto.identity;

import im.redpanda.crypto.Digest;
import im.redpanda.crypto.suite.SuiteRegistry;
import java.nio.ByteBuffer;

/**
 * The proof of work of an identity (SPEC-crypto-agility §3.1): {@code SHA-256d(fingerprint ||
 * pow_nonce)} starts with the registry's number of zero bits. The nonce is not part of the
 * fingerprint.
 */
public final class ProofOfWork {

  private ProofOfWork() {}

  /** False as well for a nonce of the wrong length. */
  public static boolean satisfies(SuiteRegistry registry, Fingerprint fingerprint, byte[] nonce) {
    if (nonce.length != registry.bundleLimits().powNonceLength()) {
      return false;
    }
    Digest digest = registry.fixedPurposeDigest("proofOfWork").orElseThrow();
    ByteBuffer input = ByteBuffer.allocate(Fingerprint.LENGTH + nonce.length);
    input.put(fingerprint.bytes()).put(nonce);
    byte[] hash = digest.hash(digest.hash(input.array()));
    int zeroBits = registry.bundleLimits().powLeadingZeroBits();
    for (int bit = 0; bit < zeroBits; bit++) {
      if ((hash[bit / 8] & (0x80 >>> (bit % 8))) != 0) {
        return false;
      }
    }
    return true;
  }

  /** The first nonce that satisfies it, counting up from zero as a big-endian u64. */
  public static byte[] search(SuiteRegistry registry, Fingerprint fingerprint) {
    ByteBuffer nonce = ByteBuffer.allocate(registry.bundleLimits().powNonceLength());
    long counter = 0;
    while (true) {
      nonce.putLong(0, counter);
      if (satisfies(registry, fingerprint, nonce.array())) {
        return nonce.array();
      }
      counter++;
    }
  }
}
