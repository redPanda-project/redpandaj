package im.redpanda.crypto;

import java.nio.ByteBuffer;
import java.util.Optional;

/**
 * Opaque identifier of one registry row for one layer (u16 on the wire, SPEC-crypto-agility §2.3).
 * The high byte is the {@link Layer}; {@code 0xFF00}–{@code 0xFFFF} is the test-only range.
 *
 * <p>The same rules as for {@link AlgId} apply: protocol code compares, reads and writes suite ids
 * but cannot name one by number. {@link #of(int)} is for the registry ({@code
 * im.redpanda.crypto.suite}) and tests only; {@code BoundedContextArchitectureTest} fails the build
 * if production code outside {@code im.redpanda.crypto..} calls it ({@code
 * idsAreNamedByNumberInTheCryptoCoreOnly}, from step 02 of T189 on), asks an id for its {@link
 * #layer()}, or uses {@link #writeTo}/{@link #readFrom} before a wire format carries an id (phase
 * 2).
 */
public final class SuiteId {

  /** Encoded length in bytes. */
  public static final int ENCODED_LENGTH = 2;

  private static final int TEST_ONLY_HIGH_BYTE = 0xFF;

  /** A large odd constant (2^32 / golden ratio): multiplying by it is a bijection on int. */
  private static final int HASH_MULTIPLIER = 0x9E3779B9;

  private final int value;

  private SuiteId(int value) {
    this.value = value;
  }

  /**
   * Names a suite by its registry number. <b>Registry only</b> — see the class comment.
   *
   * @throws IllegalArgumentException if the value does not fit an unsigned 16-bit integer
   */
  public static SuiteId of(int value) {
    if (value < 0 || value > 0xFFFF) {
      throw new IllegalArgumentException("SuiteId must be an unsigned 16-bit value: " + value);
    }
    return new SuiteId(value);
  }

  /**
   * The layer named by the high byte; empty for the test-only range and for high bytes no layer
   * uses.
   */
  public Optional<Layer> layer() {
    int high = value >>> 8;
    for (Layer layer : Layer.values()) {
      if (layer.code() == high) {
        return Optional.of(layer);
      }
    }
    return Optional.empty();
  }

  /** True for {@code 0xFF00}–{@code 0xFFFF}; production builds reject these suites. */
  public boolean isTestOnly() {
    return (value >>> 8) == TEST_ONLY_HIGH_BYTE;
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
  public static SuiteId readFrom(ByteBuffer buffer) {
    int high = buffer.get() & 0xFF;
    int low = buffer.get() & 0xFF;
    return new SuiteId((high << 8) | low);
  }

  @Override
  public boolean equals(Object obj) {
    return obj instanceof SuiteId other && other.value == value;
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
