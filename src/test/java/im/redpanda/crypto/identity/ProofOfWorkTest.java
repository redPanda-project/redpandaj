package im.redpanda.crypto.identity;

import static im.redpanda.crypto.identity.TestIdentity.ANCHOR;
import static im.redpanda.crypto.identity.TestIdentity.REGISTRY;
import static org.assertj.core.api.Assertions.assertThat;

import java.util.HexFormat;
import org.junit.jupiter.api.Test;

class ProofOfWorkTest {

  /** First counter with a zero first byte of SHA-256d, computed with Python hashlib. */
  private static final byte[] NONCE = HexFormat.of().parseHex("0000000000000182");

  @Test
  void theSearchFindsTheFirstNonce() {
    assertThat(ProofOfWork.search(REGISTRY, ANCHOR.fingerprint())).isEqualTo(NONCE);
    assertThat(ProofOfWork.satisfies(REGISTRY, ANCHOR.fingerprint(), NONCE)).isTrue();
  }

  @Test
  void anotherNonceOrAWrongLengthDoesNot() {
    byte[] before = NONCE.clone();
    before[7]--;

    assertThat(ProofOfWork.satisfies(REGISTRY, ANCHOR.fingerprint(), before)).isFalse();
    assertThat(ProofOfWork.satisfies(REGISTRY, ANCHOR.fingerprint(), new byte[7])).isFalse();
    assertThat(ProofOfWork.satisfies(REGISTRY, ANCHOR.fingerprint(), new byte[9])).isFalse();
  }
}
