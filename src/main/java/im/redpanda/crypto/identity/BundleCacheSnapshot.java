package im.redpanda.crypto.identity;

import java.util.List;

/** What {@link BundleVerifier} knows about other identities, as data to store. Immutable. */
public final class BundleCacheSnapshot {

  /** One identity: a cached bundle or, without its bytes, a tombstone. */
  public static final class Entry {

    private final byte[] fingerprint;
    private final long seq;
    private final byte[] bundleHash;
    private final long keepUntil;
    private final byte[] signedBundle;

    public Entry(
        byte[] fingerprint, long seq, byte[] bundleHash, long keepUntil, byte[] signedBundle) {
      this.fingerprint = fingerprint.clone();
      this.seq = seq;
      this.bundleHash = bundleHash.clone();
      this.keepUntil = keepUntil;
      this.signedBundle = signedBundle == null ? null : signedBundle.clone();
    }

    public byte[] fingerprint() {
      return fingerprint.clone();
    }

    /** The highest {@code seq} accepted from this identity. */
    public long seq() {
      return seq;
    }

    /** The hash of the signed {@code bundle} field with that {@code seq}. */
    public byte[] bundleHash() {
      return bundleHash.clone();
    }

    /** Unix seconds up to which lower {@code seq} values are rejected. */
    public long keepUntil() {
      return keepUntil;
    }

    /** The cached {@code SignedKeyBundle}, or {@code null} for a tombstone. */
    public byte[] signedBundle() {
      return signedBundle == null ? null : signedBundle.clone();
    }
  }

  private final List<Entry> entries;

  /**
   * @param entries tombstones first, then the cached bundles, least recently used first
   */
  public BundleCacheSnapshot(List<Entry> entries) {
    this.entries = List.copyOf(entries);
  }

  public List<Entry> entries() {
    return entries;
  }
}
