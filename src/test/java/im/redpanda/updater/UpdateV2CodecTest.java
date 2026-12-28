package im.redpanda.updater;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import im.redpanda.core.Command;
import im.redpanda.crypto.policy.UpdateStatement;
import im.redpanda.crypto.policy.UpdateVerifier;
import im.redpanda.updater.UpdateV2Codec.Answer;
import im.redpanda.updater.UpdateV2Codec.Head;
import im.redpanda.updater.UpdateV2Codec.Incomplete;
import im.redpanda.updater.UpdateV2Codec.Invalid;
import im.redpanda.updater.UpdateV2Codec.Offer;
import im.redpanda.updater.UpdateV2Codec.Read;
import im.redpanda.updater.UpdateV2Codec.Request;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.function.Function;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class UpdateV2CodecTest {

  private static final long TS = 0x0000_0199_AABB_CCDDL;
  private static final byte[] DIGEST = counting(64);
  private static final String DIGEST_HEX =
      "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f"
          + "202122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d3e3f";

  private static final String OFFER_HEX =
      "11" + "01" + "8001" + "00000199aabbccdd" + DIGEST_HEX + "00000003" + "cafe01";
  private static final String REQUEST_HEX = "12" + "02" + "ffff" + "00000199aabbccdd";
  private static final String ANSWER_HEX =
      "13" + "01" + "0001" + "00000199aabbccdd" + "00000004" + "deadbeef";

  @Test
  void offerBytesAreFixed() {
    ByteBuffer frame = UpdateV2Codec.offer(1, 0x8001, TS, DIGEST, bytes("cafe01"));

    assertThat(hex(frame)).isEqualTo(OFFER_HEX);
    Offer offer = (Offer) UpdateV2Codec.readOffer(body(OFFER_HEX));
    assertThat(offer.artifact()).isEqualTo(1);
    assertThat(offer.profile()).isEqualTo(0x8001);
    assertThat(offer.timestamp()).isEqualTo(TS);
    assertThat(offer.digest()).isEqualTo(DIGEST);
    assertThat(offer.blockLength()).isEqualTo(3);
    assertThat(offer.consumed()).isEqualTo(frame.remaining());
  }

  @Test
  void requestBytesAreFixed() {
    ByteBuffer frame = UpdateV2Codec.request(2, 0xFFFF, TS);

    assertThat(hex(frame)).isEqualTo(REQUEST_HEX);
    Request request = (Request) UpdateV2Codec.readRequest(body(REQUEST_HEX));
    assertThat(request).isEqualTo(new Request(2, 0xFFFF, TS));
    assertThat(request.consumed()).isEqualTo(frame.remaining());
  }

  @Test
  void answerBytesAreFixed() {
    ByteBuffer frame = UpdateV2Codec.answer(1, 1, TS, bytes("deadbeef"));

    assertThat(hex(frame)).isEqualTo(ANSWER_HEX);
    Answer answer = (Answer) UpdateV2Codec.readAnswer(body(ANSWER_HEX));
    assertThat(answer).isEqualTo(new Answer(1, 1, TS, 4));
    assertThat(answer.consumed()).isEqualTo(frame.remaining());
  }

  @Test
  void theCommandBytesAreTheRegisteredOnes() {
    assertThat(Command.UPDATE_V2_OFFER).isEqualTo((byte) 17);
    assertThat(Command.UPDATE_V2_REQUEST).isEqualTo((byte) 18);
    assertThat(Command.UPDATE_V2_ANSWER).isEqualTo((byte) 19);
  }

  @Test
  void theMarkerIsNoPossibleTimestamp() {
    assertThat(UpdateV2Codec.V2_MARKER).isEqualTo(0x8000_0000_0000_0002L).isNegative();
  }

  @ParameterizedTest
  @ValueSource(ints = {1, UpdateVerifier.MAX_SIGNATURE_BLOCK_BYTES})
  void offerAcceptsTheLimits(int length) {
    ByteBuffer frame = UpdateV2Codec.offer(1, 1, TS, DIGEST, new byte[length]);
    frame.get();

    assertThat(((Offer) UpdateV2Codec.readOffer(frame)).blockLength()).isEqualTo(length);
  }

  @ParameterizedTest
  @ValueSource(ints = {1, UpdateStatement.MAX_FILE_BYTES})
  void answerAcceptsTheLimits(int length) {
    ByteBuffer frame = UpdateV2Codec.answer(1, 1, TS, new byte[length]);
    frame.get();

    assertThat(((Answer) UpdateV2Codec.readAnswer(frame)).fileLength()).isEqualTo(length);
  }

  @Test
  void theLimitsAreFixed() {
    assertThat(UpdateVerifier.MAX_SIGNATURE_BLOCK_BYTES).isEqualTo(65_536);
    assertThat(UpdateStatement.MAX_FILE_BYTES).isEqualTo(40_894_464);
  }

  /** The head alone decides: nothing of the announced block has arrived here. */
  @ParameterizedTest
  @ValueSource(
      ints = {
        0,
        -1,
        Integer.MIN_VALUE,
        Integer.MAX_VALUE,
        UpdateVerifier.MAX_SIGNATURE_BLOCK_BYTES + 1
      })
  void offerRejectsALengthFromTheHeadAlone(int length) {
    ByteBuffer head = withLength(OFFER_HEX, UpdateV2Codec.OFFER_HEAD_BYTES, length);

    assertThat(UpdateV2Codec.readOffer(head)).isInstanceOf(Invalid.class);
    assertThat(head.position()).isZero();
  }

  @ParameterizedTest
  @ValueSource(
      ints = {0, -1, Integer.MIN_VALUE, Integer.MAX_VALUE, UpdateStatement.MAX_FILE_BYTES + 1})
  void answerRejectsALengthFromTheHeadAlone(int length) {
    ByteBuffer head = withLength(ANSWER_HEX, UpdateV2Codec.ANSWER_HEAD_BYTES, length);

    assertThat(UpdateV2Codec.readAnswer(head)).isInstanceOf(Invalid.class);
    assertThat(head.position()).isZero();
  }

  @ParameterizedTest
  @ValueSource(ints = {0, UpdateVerifier.MAX_SIGNATURE_BLOCK_BYTES + 1})
  void offerRefusesToBuildOutsideTheLimits(int length) {
    byte[] block = new byte[length];

    assertThatThrownBy(() -> UpdateV2Codec.offer(1, 1, TS, DIGEST, block))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @ParameterizedTest
  @ValueSource(ints = {0, UpdateStatement.MAX_FILE_BYTES + 1})
  void answerRefusesToBuildOutsideTheLimits(int length) {
    byte[] file = new byte[length];

    assertThatThrownBy(() -> UpdateV2Codec.answer(1, 1, TS, file))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @ParameterizedTest
  @ValueSource(ints = {63, 65})
  void offerRefusesAnotherDigestLength(int length) {
    byte[] digest = new byte[length];

    assertThatThrownBy(() -> UpdateV2Codec.offer(1, 1, TS, digest, new byte[1]))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void buildingRefusesValuesThatDoNotFitTheirField() {
    assertThatThrownBy(() -> UpdateV2Codec.request(-1, 1, TS))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> UpdateV2Codec.request(256, 1, TS))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> UpdateV2Codec.request(1, -1, TS))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> UpdateV2Codec.request(1, 0x1_0000, TS))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void theFieldsAreUnsigned() {
    ByteBuffer frame = UpdateV2Codec.request(255, 0x8001, -1);
    frame.get();

    assertThat(UpdateV2Codec.readRequest(frame)).isEqualTo(new Request(255, 0x8001, -1));

    ByteBuffer offer = UpdateV2Codec.offer(0x80, 1, TS, DIGEST, new byte[1]);
    offer.get();
    assertThat(((Offer) UpdateV2Codec.readOffer(offer)).artifact()).isEqualTo(0x80);

    ByteBuffer answer = UpdateV2Codec.answer(0xFF, 1, TS, new byte[1]);
    answer.get();
    assertThat(((Answer) UpdateV2Codec.readAnswer(answer)).artifact()).isEqualTo(0xFF);
  }

  /** A head says nothing about its body: every frame is complete with its last byte only. */
  @Test
  void aFrameIsCompleteWithItsLastByteOnly() {
    assertCompleteWithTheLastByte(OFFER_HEX, UpdateV2Codec::readOffer);
    assertCompleteWithTheLastByte(REQUEST_HEX, UpdateV2Codec::readRequest);
    assertCompleteWithTheLastByte(ANSWER_HEX, UpdateV2Codec::readAnswer);
  }

  private static void assertCompleteWithTheLastByte(
      String frameHex, Function<ByteBuffer, Read> read) {
    byte[] frame = bytes(frameHex);
    Head head = (Head) read.apply(body(frameHex));

    assertThat(head.consumed()).isEqualTo(frame.length);
    assertThat(head.isComplete(ByteBuffer.wrap(frame, 1, frame.length - 2))).isFalse();
    assertThat(head.isComplete(body(frameHex))).isTrue();
  }

  @Test
  void offerCutAnywhereInTheHeadIsIncomplete() {
    assertIncompleteUpToTheHead(
        OFFER_HEX, UpdateV2Codec.OFFER_HEAD_BYTES, UpdateV2Codec::readOffer, Offer.class);
  }

  @Test
  void requestCutAnywhereInTheHeadIsIncomplete() {
    assertIncompleteUpToTheHead(
        REQUEST_HEX, UpdateV2Codec.REQUEST_BYTES, UpdateV2Codec::readRequest, Request.class);
  }

  @Test
  void answerCutAnywhereInTheHeadIsIncomplete() {
    assertIncompleteUpToTheHead(
        ANSWER_HEX, UpdateV2Codec.ANSWER_HEAD_BYTES, UpdateV2Codec::readAnswer, Answer.class);
  }

  /** The frame starts at an offset, as it does behind other frames in a read buffer. */
  private static void assertIncompleteUpToTheHead(
      String frameHex, int headBytes, Function<ByteBuffer, Read> read, Class<?> head) {
    byte[] frame = bytes(frameHex);
    for (int arrived = 0; arrived <= headBytes; arrived++) {
      ByteBuffer in = ByteBuffer.wrap(frame, 1, arrived);

      Read result = read.apply(in);

      assertThat(result).isInstanceOf(arrived < headBytes ? Incomplete.class : head);
      assertThat(in.position()).isEqualTo(1);
      assertThat(in.limit()).isEqualTo(1 + arrived);
    }
  }

  private static ByteBuffer withLength(String frameHex, int headBytes, int length) {
    ByteBuffer head = ByteBuffer.wrap(Arrays.copyOfRange(bytes(frameHex), 1, 1 + headBytes));
    head.putInt(headBytes - 4, length);
    return head;
  }

  private static ByteBuffer body(String frameHex) {
    byte[] frame = bytes(frameHex);
    return ByteBuffer.wrap(frame, 1, frame.length - 1);
  }

  private static byte[] bytes(String hex) {
    return HexFormat.of().parseHex(hex);
  }

  private static String hex(ByteBuffer frame) {
    return HexFormat.of()
        .formatHex(frame.array(), frame.position(), frame.position() + frame.remaining());
  }

  private static byte[] counting(int length) {
    byte[] result = new byte[length];
    for (int i = 0; i < length; i++) {
      result[i] = (byte) i;
    }
    return result;
  }

  @Test
  void theLargestPartStaysWithinItsFrameOnProtocol24() {
    byte[] part =
        UpdateV2Codec.part(
            1, 2, 3L, 1 << 20, 0, ByteBuffer.wrap(new byte[UpdateV2Codec.PART_BYTES]));

    // the frame adds the tag, 32 bytes at most
    assertThat(part.length + 32)
        .isLessThanOrEqualTo(im.redpanda.transport.v24.CommandV24.UPDATE_V2_ANSWER.maxLength());
    assertThat(UpdateV2Codec.readPart(part)).isPresent();
    assertThat(UpdateV2Codec.readPart(Arrays.copyOf(part, part.length + 1))).isEmpty();
  }

  @Test
  void aPartOfAFileAboveTheLimitIsNone() {
    byte[] part = UpdateV2Codec.part(1, 2, 3L, 1, 0, ByteBuffer.wrap(new byte[1]));
    // u8 artifact, u16 profile, u64 ts, then the file length
    ByteBuffer.wrap(part).putInt(11, UpdateStatement.MAX_FILE_BYTES + 1);

    assertThat(UpdateV2Codec.readPart(part)).isEmpty();
  }
}
