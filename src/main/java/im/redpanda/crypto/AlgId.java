package im.redpanda.crypto;

import java.nio.ByteBuffer;

/**
 * Opaque identifier of one concrete algorithm with its parameters (u16 on the wire,
 * SPEC-crypto-agility §2.2).
 *
 * <p>Protocol code treats an {@code AlgId} as a token: it obtains one from a port ({@code
 * port.algId()}) or from the wire ({@link #readFrom}), compares it with {@code equals} and writes
 * it with {@link #writeTo}. The numeric value is deliberately not readable, there are no constants
 * in this package, and the type is a final class rather than an enum, so nothing can {@code switch}
 * over algorithms (§8.2: a new algorithm is one adapter and one registry row).
 *
 * <p>{@link #of(int)} is the only way to name an algorithm by number. It exists for the adapters
 * ({@code im.redpanda.crypto.provider.bc}), the registry ({@code im.redpanda.crypto.suite}) and
 * tests. {@code BoundedContextArchitectureTest} fails the build if production code outside {@code
 * im.redpanda.crypto..} calls it ({@code idsAreNamedByNumberInTheCryptoCoreOnly}, from step 02 of
 * T189 on), or {@link #writeTo}/{@link #readFrom} before a wire format carries an id (phase 2).
 */
public final class AlgId {

  /** Encoded length in bytes. */
  public static final int ENCODED_LENGTH = 2;

  /** A large odd constant (2^32 / golden ratio): multiplying by it is a bijection on int. */
  private static final int HASH_MULTIPLIER = 0x9E3779B9;

  private final int value;

  private AlgId(int value) {
    this.value = value;
  }

  /**
   * Names an algorithm by its registry number. <b>Registry and adapters only</b> — see the class
   * comment.
   *
   * @throws IllegalArgumentException if the value does not fit an unsigned 16-bit integer
   */
  public static AlgId of(int value) {
    if (value < 0 || value > 0xFFFF) {
      throw new IllegalArgumentException("AlgId must be an unsigned 16-bit value: " + value);
    }
    return new AlgId(value);
  }

  /** Writes the two bytes, big-endian, independent of the buffer's byte order. */
  public void writeTo(ByteBuffer buffer) {
    buffer.put((byte) (value >>> 8)).put((byte) value);
  }

  /**
   * Reads two bytes, big-endian, independent of the buffer's byte order.
   *
   * <p>The caller checks {@code buffer.remaining() >= ENCODED_LENGTH} first, as for every other
   * field of the frame it parses: this method does not, and fails with the buffer's own unchecked
   * {@link java.nio.BufferUnderflowException} on fewer than two bytes.
   */
  public static AlgId readFrom(ByteBuffer buffer) {
    int high = buffer.get() & 0xFF;
    int low = buffer.get() & 0xFF;
    return new AlgId((high << 8) | low);
  }

  @Override
  public boolean equals(Object obj) {
    return obj instanceof AlgId other && other.value == value;
  }

  /**
   * Mixed rather than the raw value, which only obscures the number: the mixing is a fixed
   * bijection, so {@code switch (id.hashCode())} with precomputed constants (or {@code switch
   * (id.toString())}) still stands in for the {@code switch} over ids that the opaque type forbids
   * (§8.2). What closes that is the ban on the id types outside {@code im.redpanda.crypto..} (step
   * 07 of T189), not this hash. Not stable across versions; never persist or transmit it.
   */
  @Override
  public int hashCode() {
    return Integer.rotateLeft(value * HASH_MULTIPLIER, 16);
  }

  @Override
  public String toString() {
    return String.format("0x%04X", value);
  }
}
