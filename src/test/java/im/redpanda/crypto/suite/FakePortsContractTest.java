package im.redpanda.crypto.suite;

import im.redpanda.crypto.Aead;
import im.redpanda.crypto.AeadContract;
import im.redpanda.crypto.DiffieHellman;
import im.redpanda.crypto.DiffieHellmanContract;
import im.redpanda.crypto.Kdf;
import im.redpanda.crypto.KdfContract;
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
