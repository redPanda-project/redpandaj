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
}
