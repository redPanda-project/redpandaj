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
 * if production code outside {@code im.redpanda.crypto..} calls it, asks an id for its {@link
 * #layer()}, or uses {@link #writeTo}/{@link #readFrom} before a wire format carries an id (phase
 * 2).
 */
public final class SuiteId {

  /** Encoded length in bytes. */
  public static final int ENCODED_LENGTH = 2;

  private static final int TEST_ONLY_HIGH_BYTE = 0xFF;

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

  /** Reads two bytes, big-endian, independent of the buffer's byte order. */
  public static SuiteId readFrom(ByteBuffer buffer) {
    int high = buffer.get() & 0xFF;
    int low = buffer.get() & 0xFF;
    return new SuiteId((high << 8) | low);
  }

  @Override
  public boolean equals(Object obj) {
    return obj instanceof SuiteId other && other.value == value;
  }

  @Override
  public int hashCode() {
    return value;
  }

  @Override
  public String toString() {
    return String.format("0x%04X", value);
  }
}
