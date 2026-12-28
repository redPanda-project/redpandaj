package im.redpanda.mailbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import im.redpanda.crypto.Layer;
import im.redpanda.crypto.suite.OnionSuite;
import im.redpanda.crypto.suite.TestSuites;
import im.redpanda.identity.KademliaId;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/** The return-path block of protocol 24, over every ONION row including {@code 0xFF01}. */
class ReturnPathV24Test {

  private static final long NOW = 1_800_000_000L;

  /** version, suite_id, expires_at, ack_oh_id, tag, hop_count. */
  private static final int FIXED_LEN = 1 + 2 + 8 + 20 + 16 + 1;

  static Stream<OnionSuite> suites() {
    return TestSuites.registry().shipped(Layer.ONION).stream()
        .map(id -> TestSuites.registry().onion(id).orElseThrow());
  }

  private static OnionSuite suite(String name) {
    return suites().filter(s -> s.name().equals(name)).findFirst().orElseThrow();
  }

  private static ReturnPathV24 parse(byte[] block) {
    return ReturnPathV24.parseExact(TestSuites.registry(), block);
  }

  private static byte[] filled(int length, int value) {
    byte[] bytes = new byte[length];
    Arrays.fill(bytes, (byte) value);
    return bytes;
  }

  private static ReturnPathV24 path(OnionSuite suite, long expiresAt, int hopCount) {
    List<ReturnPath.Hop> hops = new ArrayList<>();
    for (int i = 0; i < hopCount; i++) {
      hops.add(
          new ReturnPath.Hop(
              new KademliaId(), filled(suite.keyAgreement().publicKeyLength(), i + 1)));
    }
    return new ReturnPathV24(
        suite, expiresAt, OhId.fromBytes(filled(20, 0x11)), filled(16, 0x22), hops);
  }

  @ParameterizedTest
  @MethodSource("suites")
  void roundTripWithEveryHopCount(OnionSuite suite) {
    for (int count = 0; count <= ReturnPath.MAX_HOPS; count++) {
      ReturnPathV24 path = path(suite, NOW, count);

      byte[] block = path.serialize();
      ReturnPathV24 parsed = parse(block);

      assertThat(block).hasSize(FIXED_LEN + count * (20 + suite.keyAgreement().publicKeyLength()));
      assertThat(parsed.suite()).isSameAs(suite);
      assertThat(parsed.expiresAt()).isEqualTo(NOW);
      assertThat(parsed.ackOhId()).isEqualTo(path.ackOhId());
      assertThat(parsed.ackSessionTag()).isEqualTo(path.ackSessionTag());
      assertThat(parsed.hops()).hasSize(count);
      assertThat(parsed.serialize()).isEqualTo(block);
    }
  }

  @Test
  void theBlockHasTheseBytes() {
    KademliaId hop = new KademliaId(filled(20, 0x33));
    ReturnPathV24 path =
        new ReturnPathV24(
            suite("O-C2"),
            0x0102030405060708L,
            OhId.fromBytes(filled(20, 0x11)),
            filled(16, 0x22),
            List.of(new ReturnPath.Hop(hop, filled(32, 0x44))));
    byte[] expected =
        ByteBuffer.allocate(FIXED_LEN + 52)
            .put(new byte[] {2, 0x02, 0x02, 1, 2, 3, 4, 5, 6, 7, 8})
            .put(filled(20, 0x11))
            .put(filled(16, 0x22))
            .put((byte) 1)
            .put(filled(20, 0x33))
            .put(filled(32, 0x44))
            .array();

    assertThat(path.serialize()).isEqualTo(expected);
    assertThat(parse(expected).hops().get(0).kademliaId()).isEqualTo(hop);
  }

  @ParameterizedTest
  @MethodSource("suites")
  void truncationsAndTrailingBytesAreRefused(OnionSuite suite) {
    byte[] block = path(suite, NOW, 2).serialize();

    for (int length = 0; length < block.length; length++) {
      assertThat(parse(Arrays.copyOf(block, length))).as("length %d", length).isNull();
    }
    byte[] longer = Arrays.copyOf(block, block.length + 1);
    assertThat(parse(longer)).isNull();
    ByteBuffer buffer = ByteBuffer.wrap(longer);
    assertThat(ReturnPathV24.parse(TestSuites.registry(), buffer)).isNotNull();
    assertThat(buffer.remaining()).isEqualTo(1);
  }

  @Test
  void anotherVersionAnUnknownSuiteAndTooManyHopsAreRefused() {
    byte[] block = path(suite("O-FAKE"), NOW, ReturnPath.MAX_HOPS).serialize();
    assertThat(ReturnPathV24.parseExact(TestSuites.standardRegistry(), block)).isNull();

    byte[] version = block.clone();
    version[0] = 1;
    assertThat(parse(version)).isNull();

    byte[] unknown = block.clone();
    unknown[1] = 0x7F;
    assertThat(parse(unknown)).isNull();

    int hopLength = 20 + suite("O-FAKE").keyAgreement().publicKeyLength();
    byte[] oneMore = Arrays.copyOf(block, block.length + hopLength);
    oneMore[FIXED_LEN - 1] = ReturnPath.MAX_HOPS + 1;
    assertThat(parse(oneMore)).isNull();
    // a count with the top bit set, with room behind it for that many hops
    byte[] room = Arrays.copyOf(block, block.length + 0xFF * hopLength);
    for (int count : new int[] {0x80, 0xFF}) {
      room[FIXED_LEN - 1] = (byte) count;
      assertThat(parse(room)).as("hop count %d", count).isNull();
    }
    assertThatThrownBy(() -> path(suite("O-C1"), NOW, ReturnPath.MAX_HOPS + 1))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void validFromTheNextSecondUpToTheLifetimeAndTheClockSkew() {
    long furthest = NOW + TestSuites.registry().maxReturnPathLifetimeSeconds() + 600;

    assertThat(isValid(NOW - 1, NOW)).isFalse();
    assertThat(isValid(NOW, NOW)).isFalse();
    assertThat(isValid(NOW + 1, NOW)).isTrue();
    assertThat(isValid(furthest, NOW)).isTrue();
    assertThat(isValid(furthest + 1, NOW)).isFalse();
    // the top bit set, and the largest values: no overflow
    assertThat(isValid(Long.MIN_VALUE, NOW)).isFalse();
    assertThat(isValid(-1, NOW)).isFalse();
    assertThat(isValid(-1, 0)).isFalse();
    assertThat(isValid(Long.MAX_VALUE, 0)).isFalse();
    assertThat(isValid(Long.MAX_VALUE, Long.MAX_VALUE - 1)).isTrue();
  }

  private static boolean isValid(long expiresAt, long now) {
    return path(suite("O-C1"), expiresAt, 0).isValidAt(TestSuites.registry(), now);
  }
}
