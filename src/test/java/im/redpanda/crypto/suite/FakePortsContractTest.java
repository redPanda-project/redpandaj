package im.redpanda.crypto.suite;

import im.redpanda.crypto.Aead;
import im.redpanda.crypto.AeadContract;
import im.redpanda.crypto.DiffieHellman;
import im.redpanda.crypto.DiffieHellmanContract;
import im.redpanda.crypto.Kdf;
import im.redpanda.crypto.KdfContract;
import java.util.List;
import org.junit.jupiter.api.Nested;

/**
 * The fake algorithms of the test-only suite {@code 0xFF01} must be honest port implementations:
 * each passes the same contract as the shipped adapters (SPEC-crypto-agility §8.3). Otherwise a
 * green conformance run over the fake suite would prove nothing.
 */
class FakePortsContractTest {

  @Nested
  class FakeDiffieHellmanContract extends DiffieHellmanContract {
    @Override
    protected DiffieHellman dh() {
      return TestSuites.FAKE_DH;
    }

    /**
     * The fake wraps X25519 (see {@link TestSuites}), so its degenerate keys are X25519's behind
     * the marker byte; two of them ({@code u = 0}, {@code u = 1}) are enough to show that the
     * rejection reaches through the wrapper. The full RFC 7748 list is checked on the adapter.
     */
    @Override
    protected List<byte[]> degeneratePeerKeys() {
      byte[] uZero = new byte[TestSuites.FAKE_DH.publicKeyLength() - 1];
      byte[] uOne = uZero.clone();
      uOne[0] = 1;
      return List.of(
          FakeDiffieHellman.publicEncoding(uZero), FakeDiffieHellman.publicEncoding(uOne));
    }
  }

  @Nested
  class FakeAeadContract extends AeadContract {
    @Override
    protected Aead aead() {
      return TestSuites.FAKE_AEAD;
    }
  }

  @Nested
  class FakeKdfContract extends KdfContract {
    @Override
    protected Kdf kdf() {
      return TestSuites.FAKE_KDF;
    }
  }
}
