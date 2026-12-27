package im.redpanda.crypto.provider.bc;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.crypto.KeyPair;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.security.SecureRandomParameters;
import java.util.ArrayList;
import java.util.List;
import org.bouncycastle.crypto.CryptoServicesRegistrar;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Step 07 review pass 1, finding 1: BouncyCastle falls back to its process-wide {@link
 * CryptoServicesRegistrar#getSecureRandom()} when it is handed no random source — {@code new
 * ParametersWithRandom(key)}, or a {@code null} {@code SecureRandom} in {@code new
 * ParametersWithRandom(key, null)}, {@code new SLHDSAKeyGenerationParameters(null, ..)} or {@code
 * new MLKEMGenerator(null)}. The one-argument constructor and the registrar itself are closed by
 * {@code BoundedContextArchitectureTest.adapterRandomnessNeverFallsBackToBouncyCastlesDefault()}; a
 * {@code null} argument is not visible to ArchUnit, so these tests install a recording source as
 * BouncyCastle's default and show that key generation, encapsulation and signing of every adapter
 * that hands BouncyCastle a random source never draw from it: all randomness comes from the
 * adapter's own source, with the draw sizes the adapter declares.
 *
 * <p>The registrar is global to the test JVM; it is restored to BouncyCastle's own default ({@code
 * setSecureRandom(null)}) after every test. Surefire runs the classes of one fork one after the
 * other.
 */
class BcRegistrarRandomnessTest {

  private static final byte[] MESSAGE = "registrar".getBytes(StandardCharsets.UTF_8);
  private static final byte[] NO_LABEL = new byte[0];

  private final CallRecordingRandom registrar = new CallRecordingRandom();

  @BeforeEach
  void installRecordingDefault() {
    CryptoServicesRegistrar.setSecureRandom(registrar);
  }

  @AfterEach
  void restoreBouncyCastlesDefault() {
    CryptoServicesRegistrar.setSecureRandom(null);
  }

  @Test
  void theRecordingDefaultIsWhatBouncyCastleFallsBackTo() {
    // Self-test of the setup: without it, "never drawn" below would prove nothing.
    CryptoServicesRegistrar.getSecureRandom().nextBytes(new byte[3]);
    assertThat(registrar.calls()).containsExactly("nextBytes(3)");
  }

  @Test
  void mlKem1024DrawsFromItsOwnSourceOnly() throws Exception {
    BcMlKem1024 production = new BcMlKem1024();
    production.encapsulate(production.generateKeyPair().publicKey());

    RecordingRandom own = new RecordingRandom();
    BcMlKem1024 recording = new BcMlKem1024(own);
    KeyPair keys = recording.generateKeyPair();
    recording.decapsulate(keys.privateKey(), recording.encapsulate(keys.publicKey()).ciphertext());

    assertThat(own.draws()).containsExactly(64, 32);
    assertThat(registrar.calls()).as("BouncyCastle's process-wide default").isEmpty();
  }

  @Test
  void mlKem1024X25519DrawsFromItsOwnSourceOnly() throws Exception {
    BcMlKem1024X25519 production = new BcMlKem1024X25519();
    production.encapsulate(production.generateKeyPair().publicKey());

    RecordingRandom own = new RecordingRandom();
    BcMlKem1024X25519 recording = new BcMlKem1024X25519(own);
    KeyPair keys = recording.generateKeyPair();
    recording.decapsulate(keys.privateKey(), recording.encapsulate(keys.publicKey()).ciphertext());

    assertThat(own.draws()).containsExactly(32, 32, 32);
    assertThat(registrar.calls()).as("BouncyCastle's process-wide default").isEmpty();
  }

  @Test
  void mlDsa87DrawsFromItsOwnSourceOnly() throws Exception {
    BcMlDsa87 production = new BcMlDsa87();
    KeyPair productionKeys = production.generateKeyPair();
    production.sign(productionKeys.privateKey(), MESSAGE);

    RecordingRandom own = new RecordingRandom();
    BcMlDsa87 recording = new BcMlDsa87(own);
    KeyPair keys = recording.generateKeyPair();
    byte[] signature = recording.sign(keys.privateKey(), MESSAGE);
    assertThat(recording.verify(keys.publicKey(), MESSAGE, signature)).isTrue();
    recording.deriveKeyPair(new byte[32], NO_LABEL);

    assertThat(own.draws()).as("seed xi, then rnd").containsExactly(32, 32);
    assertThat(registrar.calls()).as("BouncyCastle's process-wide default").isEmpty();
  }

  @Test
  void slhDsaSha2256sDrawsFromItsOwnSourceOnly() throws Exception {
    BcSlhDsaSha2256s production = new BcSlhDsaSha2256s();
    KeyPair productionKeys = production.generateKeyPair();
    production.sign(productionKeys.privateKey(), MESSAGE);

    RecordingRandom own = new RecordingRandom();
    BcSlhDsaSha2256s recording = new BcSlhDsaSha2256s(own);
    KeyPair keys = recording.generateKeyPair();
    byte[] signature = recording.sign(keys.privateKey(), MESSAGE);
    assertThat(recording.verify(keys.publicKey(), MESSAGE, signature)).isTrue();
    recording.deriveKeyPair(new byte[96], NO_LABEL);

    assertThat(own.draws())
        .as("SK.seed || SK.prf || PK.seed, then opt_rand")
        .containsExactly(96, 32);
    assertThat(registrar.calls()).as("BouncyCastle's process-wide default").isEmpty();
  }

  /**
   * Records every way to draw from a {@link SecureRandom}: both {@code nextBytes} (the final {@code
   * next(int)} behind {@code nextInt}, {@code nextLong} and the streams calls the one-argument
   * form) and {@code generateSeed}. It still returns bytes, so an unexpected draw fails the
   * assertion here, not somewhere inside BouncyCastle.
   */
  private static final class CallRecordingRandom extends SecureRandom {

    private static final long serialVersionUID = 1L;

    private final transient List<String> calls = new ArrayList<>();

    @Override
    public synchronized void nextBytes(byte[] bytes) {
      calls.add("nextBytes(" + bytes.length + ")");
      super.nextBytes(bytes);
    }

    @Override
    public synchronized void nextBytes(byte[] bytes, SecureRandomParameters params) {
      calls.add("nextBytes(" + bytes.length + ", params)");
      super.nextBytes(bytes, params);
    }

    @Override
    public synchronized byte[] generateSeed(int numBytes) {
      calls.add("generateSeed(" + numBytes + ")");
      return super.generateSeed(numBytes);
    }

    synchronized List<String> calls() {
      return List.copyOf(calls);
    }
  }
}
