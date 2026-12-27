package im.redpanda.crypto;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

/**
 * A composite signature (SPEC-crypto-agility §2.4): a list of {@code (AlgId, signature)} entries in
 * strictly ascending {@code AlgId} order, one per member of the signer's signature set.
 *
 * <p>Immutable; every byte array is copied on the way in and on the way out. The constructor
 * rejects an unsorted list and two entries for one {@code AlgId}, so a block of this type is never
 * reordered and never has duplicates. Whether its entries are the <em>right</em> ones is not a
 * property of the block: the required set comes from the signer's identity, and {@code
 * im.redpanda.crypto.suite.SignatureSet#verify} checks it.
 *
 * <p>The wire encoding is the {@code SignatureBlock} message of {@code crypto.proto}, translated by
 * {@code im.redpanda.crypto.proto.CryptoProtoCodec}.
 */
public final class SignatureBlock {

  /** One component: the algorithm and its signature bytes. */
  public static final class Entry {

    private final AlgId algId;
    private final byte[] signature;

    /**
     * @param algId the algorithm that produced the signature
     * @param signature the signature bytes, copied
     */
    public Entry(AlgId algId, byte[] signature) {
      this.algId = Objects.requireNonNull(algId, "algId");
      this.signature = Objects.requireNonNull(signature, "signature").clone();
    }

    public AlgId algId() {
      return algId;
    }

    /** A copy of the signature bytes. */
    public byte[] signature() {
      return signature.clone();
    }

    @Override
    public boolean equals(Object obj) {
      return obj instanceof Entry other
          && other.algId.equals(algId)
          && Arrays.equals(other.signature, signature);
    }

    @Override
    public int hashCode() {
      return 31 * algId.hashCode() + Arrays.hashCode(signature);
    }

    @Override
    public String toString() {
      return algId + ":" + signature.length + "B";
    }
  }

  private final List<Entry> entries;

  /**
   * @param entries the components in strictly ascending {@code AlgId} order
   * @throws IllegalArgumentException if the list is unsorted or names an {@code AlgId} twice
   */
  public SignatureBlock(List<Entry> entries) {
    Objects.requireNonNull(entries, "entries");
    List<Entry> copy = new ArrayList<>(entries.size());
    int previous = -1;
    for (Entry entry : entries) {
      Objects.requireNonNull(entry, "entry");
      int current = u16(entry.algId());
      if (current <= previous) {
        throw new IllegalArgumentException(
            "signature block entries must be in strictly ascending AlgId order without"
                + " duplicates: "
                + entry.algId()
                + " follows "
                + AlgId.of(previous));
      }
      previous = current;
      copy.add(entry);
    }
    this.entries = List.copyOf(copy);
  }

  /** The entries, ascending by {@code AlgId}; the list is unmodifiable, the entries immutable. */
  public List<Entry> entries() {
    return entries;
  }

  /** The algorithms of the entries, ascending. */
  public List<AlgId> algIds() {
    return entries.stream().map(Entry::algId).toList();
  }

  public int size() {
    return entries.size();
  }

  @Override
  public boolean equals(Object obj) {
    return obj instanceof SignatureBlock other && other.entries.equals(entries);
  }

  @Override
  public int hashCode() {
    return entries.hashCode();
  }

  @Override
  public String toString() {
    return "SignatureBlock" + entries;
  }

  /** The u16 value of an id, read back from its encoding: the order of the block. */
  private static int u16(AlgId id) {
    ByteBuffer buffer = ByteBuffer.allocate(AlgId.ENCODED_LENGTH);
    id.writeTo(buffer);
    return buffer.getShort(0) & 0xFFFF;
  }
}
