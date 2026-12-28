package im.redpanda.crypto.identity;

import java.util.List;

/**
 * What a node has to keep about its own identity. Immutable.
 *
 * <p>A key is one opaque byte string, the encoding of its algorithm followed by its seed; only
 * {@link OwnIdentity} interprets it. Expanded private keys are never part of it.
 */
public final class IdentityState {

  // the three key fields are transient: a reflective serialiser (Gson) must never write key
  // material
  // out, whatever object the state hangs on
  private final transient List<byte[]> anchorKeys;
  private final byte[] powNonce;
  private final long seq;
  private final transient List<byte[]> sigKeys;
  private final transient List<byte[]> kemKeys;
  private final byte[] signedBundle;
  private final long hopKeyNotAfter;
  private final transient List<RetiredKey> retiredKemKeys;

  /** A replaced private key behind {@code kem_keys} and the last second it is still needed. */
  public static final class RetiredKey {

    private final transient byte[] key;
    private final long keepUntil;

    public RetiredKey(byte[] key, long keepUntil) {
      this.key = key.clone();
      this.keepUntil = keepUntil;
    }

    public byte[] key() {
      return key.clone();
    }

    public long keepUntil() {
      return keepUntil;
    }

    /** No key material. */
    @Override
    public String toString() {
      return "RetiredKey[keepUntil=" + keepUntil + "]";
    }
  }

  /** A state without replaced keys, in which no {@code not_after} of the keys is recorded. */
  public IdentityState(
      List<byte[]> anchorKeys,
      byte[] powNonce,
      long seq,
      List<byte[]> sigKeys,
      List<byte[]> kemKeys,
      byte[] signedBundle) {
    this(anchorKeys, powNonce, seq, sigKeys, kemKeys, signedBundle, 0, List.of());
  }

  /**
   * @param anchorKeys the private keys of the anchor
   * @param powNonce the proof-of-work nonce of the anchor
   * @param seq the highest {@code seq} ever assigned, 0 before the first
   * @param sigKeys the private operational signature keys
   * @param kemKeys the private keys behind {@code kem_keys}
   * @param signedBundle the latest {@code SignedKeyBundle}, or {@code null}
   * @param hopKeyNotAfter the latest {@code not_after} of any stored bundle that carried the {@code
   *     kemKeys}, 0 if it is not recorded
   * @param retiredKemKeys replaced {@code kemKeys} that are still needed, newest first
   */
  public IdentityState(
      List<byte[]> anchorKeys,
      byte[] powNonce,
      long seq,
      List<byte[]> sigKeys,
      List<byte[]> kemKeys,
      byte[] signedBundle,
      long hopKeyNotAfter,
      List<RetiredKey> retiredKemKeys) {
    this.anchorKeys = copy(anchorKeys);
    this.powNonce = powNonce.clone();
    this.seq = seq;
    this.sigKeys = copy(sigKeys);
    this.kemKeys = copy(kemKeys);
    this.signedBundle = signedBundle == null ? null : signedBundle.clone();
    this.hopKeyNotAfter = hopKeyNotAfter;
    this.retiredKemKeys = List.copyOf(retiredKemKeys);
  }

  private static List<byte[]> copy(List<byte[]> keys) {
    return keys.stream().map(byte[]::clone).toList();
  }

  public List<byte[]> anchorKeys() {
    return copy(anchorKeys);
  }

  public byte[] powNonce() {
    return powNonce.clone();
  }

  public long seq() {
    return seq;
  }

  public List<byte[]> sigKeys() {
    return copy(sigKeys);
  }

  public List<byte[]> kemKeys() {
    return copy(kemKeys);
  }

  /** A copy, or {@code null} if no bundle was signed and stored yet. */
  public byte[] signedBundle() {
    return signedBundle == null ? null : signedBundle.clone();
  }

  public long hopKeyNotAfter() {
    return hopKeyNotAfter;
  }

  public List<RetiredKey> retiredKemKeys() {
    return retiredKemKeys;
  }

  IdentityState withSeq(long newSeq) {
    return new IdentityState(
        anchorKeys,
        powNonce,
        newSeq,
        sigKeys,
        kemKeys,
        signedBundle,
        hopKeyNotAfter,
        retiredKemKeys);
  }

  IdentityState withSignedBundle(byte[] bundle) {
    return new IdentityState(
        anchorKeys, powNonce, seq, sigKeys, kemKeys, bundle, hopKeyNotAfter, retiredKemKeys);
  }

  IdentityState withHopKeys(List<byte[]> keys, long notAfter, List<RetiredKey> retired) {
    return new IdentityState(
        anchorKeys, powNonce, seq, sigKeys, keys, signedBundle, notAfter, retired);
  }

  /** No key material. */
  @Override
  public String toString() {
    return "IdentityState[seq=" + seq + "]";
  }
}
