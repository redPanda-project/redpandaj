package im.redpanda.crypto.suite;

import im.redpanda.crypto.Aead;
import im.redpanda.crypto.AeadContract;
import im.redpanda.crypto.DiffieHellman;
import im.redpanda.crypto.DiffieHellmanContract;
import im.redpanda.crypto.Kdf;
import im.redpanda.crypto.KdfContract;
import im.redpanda.crypto.Kem;
import im.redpanda.crypto.KemContract;
import java.util.HexFormat;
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

  @Nested
  class FakeKemContract extends KemContract {
    @Override
    protected Kem kem() {
      return TestSuites.fakeKemLink().kem();
    }

    /** Computed outside the fake, from the SHA-512 formulas of {@link FakeKem}. */
    @Override
    protected List<KnownAnswer> knownAnswers() {
      byte[] seed = new byte[43];
      byte[] ciphertext = new byte[44];
      for (int i = 0; i < seed.length; i++) {
        seed[i] = (byte) i;
      }
      for (int i = 0; i < ciphertext.length; i++) {
        ciphertext[i] = (byte) (100 + i);
      }
      return List.of(
          new KnownAnswer(
              seed,
              NO_LABEL,
              ciphertext,
              HexFormat.of()
                  .parseHex(
                      "636d31c06b325a681661974c6dbcb9bd7b56b7b7ad0c8b5325d841fd05b48a8fa8b8d7789243004fdf55bdfa2b")));
    }

    /** The fake has no Diffie-Hellman part. */
    @Override
    protected List<byte[]> degenerateRecipientKeys() {
      return List.of();
    }
  }
}
