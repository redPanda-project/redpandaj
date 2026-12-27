package im.redpanda.identity;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.crypto.identity.Fingerprint;
import im.redpanda.crypto.suite.Protocol24Suites;
import java.util.Arrays;
import java.util.HexFormat;
import org.junit.jupiter.api.Test;

class KademliaIdFingerprintTest {

  @Test
  void theRoutingIdIsTheFirst20BytesOfTheFingerprint() {
    byte[] bytes = new byte[Fingerprint.LENGTH];
    for (int i = 0; i < bytes.length; i++) {
      bytes[i] = (byte) i;
    }

    KademliaId id = KademliaId.fromFingerprint(new Fingerprint(bytes));

    assertThat(id.getBytes()).isEqualTo(Arrays.copyOf(bytes, 20));
  }

  @Test
  void theRoutingIdOfTheTestAnchor() {
    Fingerprint testAnchor =
        new Fingerprint(
            HexFormat.of()
                .parseHex("4d5dd3314e85ba7eb5a941598c27dff718c3079006a93e9e33e087fc9fb51802"));

    assertThat(KademliaId.fromFingerprint(testAnchor).getBytes())
        .isEqualTo(HexFormat.of().parseHex("4d5dd3314e85ba7eb5a941598c27dff718c30790"));
  }

  @Test
  void theBundleProofOfWorkAsksForAsManyBitsAsTheNodeIdDoes() {
    assertThat(Protocol24Suites.registry().bundleLimits().powLeadingZeroBits())
        .isEqualTo(NodeId.POW_MIN_LEADING_ZERO_BITS);
  }
}
