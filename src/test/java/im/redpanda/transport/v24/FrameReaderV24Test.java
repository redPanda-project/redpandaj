package im.redpanda.transport.v24;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class FrameReaderV24Test {

  private static final FrameReaderV24.Accepts ANY = type -> true;

  private final FrameReaderV24 reader = new FrameReaderV24();

  @Test
  void aFrameArrivingByteByByteComesOutOnce() throws HandshakeRejectedV24 {
    byte[] frame = {0x21, 0, 0, 0, 3, 7, 8, 9};

    for (int i = 0; i < frame.length - 1; i++) {
      reader.feed(new byte[] {frame[i]});
      assertThat(reader.next(ANY, 0)).isEmpty();
    }
    reader.feed(new byte[] {frame[frame.length - 1]});

    FrameReaderV24.Frame read = reader.next(ANY, 0).orElseThrow();
    assertThat(read.type()).isEqualTo((byte) 0x21);
    assertThat(read.body()).containsExactly(7, 8, 9);
    assertThat(reader.next(ANY, 0)).isEmpty();
    assertThat(reader.capacity()).isZero();
  }

  @Test
  void severalFramesOfOneChunkComeOutOneByOne() throws HandshakeRejectedV24 {
    byte[] chunk = {5, 0, 0, 0, 0, 0x26, 0, 0, 0, 1, 42, 6, 0, 0, 0, 2, 1};
    reader.feed(chunk);

    assertThat(reader.next(ANY, 0).orElseThrow().body()).isEmpty();
    assertThat(reader.next(ANY, 0).orElseThrow().body()).containsExactly(42);
    assertThat(reader.next(ANY, 0)).isEmpty();
    reader.feed(new byte[] {2});
    FrameReaderV24.Frame last = reader.next(ANY, 0).orElseThrow();
    assertThat(last.type()).isEqualTo((byte) 6);
    assertThat(last.body()).containsExactly(1, 2);
  }

  @Test
  void theNextHeaderIsJudgedWithWhatTheCallerExpectsThen() throws HandshakeRejectedV24 {
    reader.feed(new byte[] {0x21, 0, 0, 0, 0, 0x23, 0, 0, 0, 0});

    assertThat(reader.next(type -> type == FrameTypeV24.SERVER_HELLO, 0)).isPresent();
    assertThat(reader.next(type -> type == FrameTypeV24.IDENTITY, 0)).isPresent();
  }

  @Test
  void aTypeTheCallerDoesNotExpectIsRejectedOnTheHeader() {
    reader.feed(header(0x6B, 100));

    assertRejected(type -> type == FrameTypeV24.CLIENT_HELLO, 0, "UNEXPECTED_TYPE");
  }

  @Test
  void theLimitOfTheTypeIsCheckedBeforeTheBody() throws HandshakeRejectedV24 {
    reader.feed(header(0x20, 4096));
    assertThat(reader.next(ANY, 0)).isEmpty();
    reader.feed(new byte[4096]);
    assertThat(reader.next(ANY, 0).orElseThrow().body()).hasSize(4096);

    reader.feed(header(0x20, 4097));
    assertRejected(ANY, 0, "FRAME_TOO_LONG");
  }

  @Test
  void aLengthAbove31BitsDoesNotWrap() {
    for (int length : new int[] {Integer.MIN_VALUE, -1, -5}) {
      FrameReaderV24 fresh = new FrameReaderV24();
      fresh.feed(header(0x23, length));
      assertThatThrownBy(() -> fresh.next(ANY, 0))
          .isInstanceOf(HandshakeRejectedV24.class)
          .hasMessage("FRAME_TOO_LONG");
    }
  }

  @Test
  void anEncryptedFrameShorterThanItsTagIsRejected() throws HandshakeRejectedV24 {
    reader.feed(header(5, 16));
    reader.feed(new byte[16]);
    assertThat(reader.next(ANY, 16)).isPresent();

    reader.feed(header(5, 15));
    assertRejected(ANY, 16, "FRAME_TOO_SHORT");
  }

  @Test
  void aRejectionIsFinalAndDropsWhatIsFed() {
    reader.feed(header(0x20, 5000));
    assertRejected(ANY, 0, "FRAME_TOO_LONG");

    reader.feed(new byte[] {5, 0, 0, 0, 0});

    assertThat(reader.buffered()).isZero();
    assertRejected(ANY, 0, "FRAME_TOO_LONG");
  }

  @Test
  void theBufferGrowsWithWhatIsFedNotWithWhatTheHeaderClaims() throws HandshakeRejectedV24 {
    reader.feed(header(0x23, 65_536));
    assertThat(reader.next(ANY, 0)).isEmpty();
    assertThat(reader.capacity()).isLessThanOrEqualTo(2 * FrameReaderV24.HEADER_LENGTH);

    for (int i = 0; i < 1000; i++) {
      reader.feed(new byte[] {(byte) i});
      assertThat(reader.capacity()).isLessThanOrEqualTo(2 * reader.buffered());
    }
  }

  @Test
  void theCapacityIsReleasedWhenALargeFrameIsHandedOut() throws HandshakeRejectedV24 {
    byte[] frame = HandshakeCodecV24.frame(FrameTypeV24.IDENTITY, new byte[65_536]);
    byte[] stream = java.util.Arrays.copyOf(frame, frame.length + 1);
    stream[frame.length] = FrameTypeV24.VERIFY;
    for (int from = 0; from < stream.length; from += 8192) {
      reader.feed(java.util.Arrays.copyOfRange(stream, from, Math.min(from + 8192, stream.length)));
    }

    assertThat(reader.next(ANY, 0)).isPresent();

    assertThat(reader.buffered()).isOne();
    assertThat(reader.capacity()).isOne();
    reader.feed(new byte[] {0, 0, 0, 1, 9});
    assertThat(reader.next(ANY, 0).orElseThrow().body()).containsExactly(9);
    assertThat(reader.capacity()).isZero();
  }

  @Test
  void theBytesOfAFrameSurviveTheGrowthAfterTheFrameBeforeIt() throws HandshakeRejectedV24 {
    byte[] first = HandshakeCodecV24.frame(FrameTypeV24.IDENTITY, pattern(2));
    byte[] second = HandshakeCodecV24.frame(FrameTypeV24.IDENTITY, pattern(400));
    byte[] chunk = java.util.Arrays.copyOf(first, first.length + 205);
    System.arraycopy(second, 0, chunk, first.length, 205);
    reader.feed(chunk);
    assertThat(reader.next(ANY, 0).orElseThrow().body()).isEqualTo(pattern(2));

    reader.feed(java.util.Arrays.copyOfRange(second, 205, second.length));

    assertThat(reader.next(ANY, 0).orElseThrow().body()).isEqualTo(pattern(400));
  }

  @Test
  void theBufferGrowsInFewStepsWhenAFrameArrivesByteByByte() throws HandshakeRejectedV24 {
    byte[] frame = HandshakeCodecV24.frame(FrameTypeV24.IDENTITY, new byte[65_536]);
    int growths = 0;
    int capacity = reader.capacity();

    for (byte b : frame) {
      reader.feed(new byte[] {b});
      if (reader.capacity() != capacity) {
        growths++;
        capacity = reader.capacity();
      }
    }

    assertThat(growths).isLessThanOrEqualTo(20);
    assertThat(reader.next(ANY, 0)).isPresent();
  }

  @Test
  void theFrameOfTheCodecIsReadBack() throws HandshakeRejectedV24 {
    List<Integer> lengths = new ArrayList<>();
    for (int length : new int[] {0, 1, 300, 4000}) {
      reader.feed(HandshakeCodecV24.frame(FrameTypeV24.IDENTITY, new byte[length]));
    }
    Optional<FrameReaderV24.Frame> frame = reader.next(ANY, 0);
    while (frame.isPresent()) {
      lengths.add(frame.get().body().length);
      frame = reader.next(ANY, 0);
    }
    assertThat(lengths).containsExactly(0, 1, 300, 4000);
    assertThat(HandshakeCodecV24.frame((byte) 0x25, new byte[] {9, 8}))
        .containsExactly(0x25, 0, 0, 0, 2, 9, 8);
  }

  private void assertRejected(FrameReaderV24.Accepts accepts, int minimum, String reason) {
    assertThatThrownBy(() -> reader.next(accepts, minimum))
        .isInstanceOf(HandshakeRejectedV24.class)
        .hasMessage(reason);
  }

  private static byte[] pattern(int length) {
    byte[] bytes = new byte[length];
    for (int i = 0; i < length; i++) {
      bytes[i] = (byte) (i % 251 + 1);
    }
    return bytes;
  }

  private static byte[] header(int type, int length) {
    return ByteBuffer.allocate(5).put((byte) type).putInt(length).array();
  }

  @Test
  void theSmallestLengthIsGivenByTheType() throws HandshakeRejectedV24 {
    FrameReaderV24.MinimumLength minimum = type -> type == FrameTypeV24.POLICY_OFFER ? 0 : 16;
    FrameReaderV24 reader = new FrameReaderV24();
    reader.feed(HandshakeCodecV24.frame(FrameTypeV24.POLICY_OFFER, new byte[1]));
    reader.feed(HandshakeCodecV24.frame(FrameTypeV24.IDENTITY, new byte[1]));

    assertThat(reader.next(type -> true, minimum)).isPresent();
    assertThatThrownBy(() -> reader.next(type -> true, minimum))
        .isInstanceOfSatisfying(
            HandshakeRejectedV24.class,
            e -> assertThat(e.failure()).isEqualTo(HandshakeFailureV24.FRAME_TOO_SHORT));
  }
}
