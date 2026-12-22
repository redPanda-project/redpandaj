package im.redpanda.identity;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.crypto.identity.Fingerprint;
import im.redpanda.crypto.suite.Protocol24Suites;
import java.util.Arrays;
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
  void theBundleProofOfWorkAsksForAsManyBitsAsTheNodeIdDoes() {
    assertThat(Protocol24Suites.registry().bundleLimits().powLeadingZeroBits())
        .isEqualTo(NodeId.POW_MIN_LEADING_ZERO_BITS);
  }
}
