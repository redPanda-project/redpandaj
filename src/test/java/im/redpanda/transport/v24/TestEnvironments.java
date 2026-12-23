package im.redpanda.transport.v24;

import im.redpanda.crypto.Encapsulation;
import im.redpanda.crypto.Kem;
import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.SuiteId;
import im.redpanda.crypto.identity.BundleVerifier;
import im.redpanda.crypto.policy.PolicyView;
import im.redpanda.crypto.suite.Protocol24Suites;
import java.security.GeneralSecurityException;
import java.security.InvalidKeyException;
import java.util.List;
import java.util.function.Supplier;

/** Handshake environments for tests of the links, with the key agreement operations observed. */
public final class TestEnvironments {

  private TestEnvironments() {}

  /**
   * An environment over the suites of this build whose policy accepts exactly {@code suites}.
   *
   * @param onKem runs on the thread of every key generation, encapsulation and decapsulation
   */
  public static HandshakeV24.Environment environment(
      BundleVerifier bundles, Supplier<byte[]> nonces, Runnable onKem, SuiteId... suites) {
    PolicyView view = Handshakes.view(List.of(suites));
    HandshakeV24.KemOps observed =
        new HandshakeV24.KemOps() {
          @Override
          public KeyPair generate(Kem kem) {
            onKem.run();
            return kem.generateKeyPair();
          }

          @Override
          public Encapsulation encapsulate(Kem kem, PublicKey publicKey)
              throws InvalidKeyException {
            onKem.run();
            return kem.encapsulate(publicKey);
          }

          @Override
          public byte[] decapsulate(Kem kem, PrivateKey privateKey, byte[] ciphertext)
              throws GeneralSecurityException {
            onKem.run();
            return kem.decapsulate(privateKey, ciphertext);
          }
        };
    return new HandshakeV24.Environment(
        Protocol24Suites.registry(), () -> view, bundles, nonces, observed);
  }
}
