package im.redpanda.transport.v24;

import im.redpanda.crypto.Encapsulation;
import im.redpanda.crypto.Kem;
import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.SuiteId;
import im.redpanda.crypto.identity.BundleVerifier;
import im.redpanda.crypto.policy.PolicyView;
import im.redpanda.crypto.policy.SuiteState;
import im.redpanda.crypto.suite.Protocol24Suites;
import im.redpanda.crypto.suite.SuiteRegistry;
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
    return environment(Protocol24Suites.registry(), bundles, nonces, onKem, suites);
  }

  /** The same over the LINK suites of {@code registry}, for a node that ships other ones. */
  public static HandshakeV24.Environment environment(
      SuiteRegistry registry,
      BundleVerifier bundles,
      Supplier<byte[]> nonces,
      Runnable onKem,
      SuiteId... suites) {
    return environment(registry, bundles, nonces, onKem, Handshakes.view(List.of(suites)));
  }

  /** The same with a policy at {@code epoch}, for a node whose real policy is compared with it. */
  public static HandshakeV24.Environment environmentAt(
      long epoch, BundleVerifier bundles, Supplier<byte[]> nonces, SuiteId... suites) {
    return environment(
        Protocol24Suites.registry(),
        bundles,
        nonces,
        () -> {},
        Handshakes.view(List.of(suites), epoch));
  }

  /** An environment whose policy still accepts {@code suites} and has them as SUNSET. */
  public static HandshakeV24.Environment sunsetEnvironment(
      BundleVerifier bundles, Supplier<byte[]> nonces, SuiteId... suites) {
    return environment(
        Protocol24Suites.registry(),
        bundles,
        nonces,
        () -> {},
        Handshakes.view(List.of(suites), 7, SuiteState.SUNSET));
  }

  private static HandshakeV24.Environment environment(
      SuiteRegistry registry,
      BundleVerifier bundles,
      Supplier<byte[]> nonces,
      Runnable onKem,
      PolicyView view) {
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
        registry, Handshakes.fixed(() -> view), bundles, nonces, observed);
  }

  /**
   * The size of the buffer for held frames of a {@link HandshakeV24} or of the {@link
   * EstablishedV24} it has become.
   */
  public static int heldCapacity(Object side) {
    try {
      var field = side.getClass().getDeclaredField("earlyFrames");
      field.setAccessible(true);
      return ((EarlyFramesV24) field.get(side)).capacity();
    } catch (ReflectiveOperationException e) {
      throw new IllegalStateException(e);
    }
  }
}
