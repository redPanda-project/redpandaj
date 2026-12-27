package im.redpanda.transport.v24;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.crypto.Kdf;
import im.redpanda.crypto.suite.TestSuites;
import java.security.MessageDigest;
import java.util.HexFormat;
import org.junit.jupiter.api.Test;

class TranscriptV24Test {

  @Test
  void theTranscriptIsTheConcatenationOfThePlaintextFrames() throws Exception {
    Kdf kdf = TestSuites.fakeKemLink().kdf();
    TranscriptV24 transcript = new TranscriptV24();
    byte[] body = {1, 2, 3};

    transcript.append(FrameTypeV24.CLIENT_HELLO, body);
    body[0] = 9;
    byte[] first = transcript.hash(kdf);
    transcript.append(FrameTypeV24.VERIFY, new byte[0]);

    byte[] expected = HexFormat.of().parseHex("20000000030102032500000000");
    assertThat(transcript.bytes()).isEqualTo(expected);
    assertThat(transcript.hash(kdf))
        .isEqualTo(MessageDigest.getInstance("SHA-384").digest(expected));
    assertThat(first)
        .isEqualTo(
            MessageDigest.getInstance("SHA-384")
                .digest(HexFormat.of().parseHex("2000000003010203")));
  }

  /** After a retry: the hash of the first hello frame, bare, then the frames that follow it. */
  @Test
  void afterARetryTheFirstHelloStandsAsItsHash() throws Exception {
    Kdf kdf = TestSuites.fakeKemLink().kdf();
    TranscriptV24 transcript = new TranscriptV24();

    transcript.append(FrameTypeV24.CLIENT_HELLO, new byte[] {1, 2, 3});
    transcript.retry(kdf);
    transcript.append(FrameTypeV24.SERVER_HELLO, new byte[] {4});
    transcript.append(FrameTypeV24.CLIENT_HELLO, new byte[] {5, 6});
    transcript.append(FrameTypeV24.SERVER_HELLO, new byte[] {7});

    HexFormat hex = HexFormat.of();
    byte[] firstHello =
        MessageDigest.getInstance("SHA-384").digest(hex.parseHex("2000000003010203"));
    byte[] expected =
        hex.parseHex(
            hex.formatHex(firstHello) + "210000000104" + "20000000020506" + "210000000107");
    assertThat(transcript.bytes()).isEqualTo(expected);
    assertThat(transcript.hash(kdf))
        .isEqualTo(MessageDigest.getInstance("SHA-384").digest(expected));
  }
}
