package im.redpanda.crypto;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.security.GeneralSecurityException;
import java.security.InvalidKeyException;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Contract every {@link Kem} implementation must pass (SPEC-crypto-agility §8.3, "Liskov").
 *
 * <p>MS-CA phase 1 has no production {@code Kem} (protocol 23 runs raw X25519 through {@link
 * DiffieHellman}). The contract runs against the test-only KEM in {@code
 * im.redpanda.crypto.provider.bc.TestOnlyDhKemTest} so that it is known to pass for a correct KEM;
 * the DHKEM, ML-KEM and {@code HybridKem} of phase 2 start from the same contract.
 */
public abstract class KemContract {

  /** An AlgId no real algorithm uses, for "handle of another algorithm" cases. */
  protected static final AlgId FOREIGN_ALG_ID = AlgId.of(0xFFFE);

  protected static final byte[] NO_LABEL = new byte[0];

  /** The implementation under test. */
  protected abstract Kem kem();

  /**
   * A decapsulation with a known answer: the recipient key pair is {@code deriveKeyPair(seed,
   * label)}, and decapsulating {@code ciphertext} with its private key yields {@code sharedSecret}.
   */
  public record KnownAnswer(byte[] seed, byte[] label, byte[] ciphertext, byte[] sharedSecret) {}

  /**
   * Known answers of the algorithm, at least one: the published vectors of the standard (RFC 9180,
   * FIPS 203) or, for a construction without them, vectors computed outside the implementation.
   * Every other case of this contract compares the KEM only with itself, and a combiner that drops
   * the private part ({@code secret = KDF(public data)}) passes all of them: encapsulate and
   * decapsulate agree, every encapsulation is fresh, and a wrong key changes the public data.
   */
  protected abstract List<KnownAnswer> knownAnswers();

  /**
   * Well-formed recipient public key encodings ({@link Kem#publicKeyLength()} bytes each) that
   * {@link Kem#encapsulate} must reject with {@link InvalidKeyException}, because the shared secret
   * would not depend on any private value: for a KEM with a Diffie-Hellman part (DHKEM, the
   * classical half of a hybrid) the degenerate peer keys of its DH, as in {@code
   * DiffieHellmanContract#degeneratePeerKeys()}. Empty only for a KEM without a DH part (ML-KEM),
   * and the override says why.
   */
  protected abstract List<byte[]> degenerateRecipientKeys();

  @Test
  public void contract_encapsulatingToADegenerateRecipientKeyThrows() {
    Kem kem = kem();
    for (byte[] encoded : degenerateRecipientKeys()) {
      String hex = HexFormat.of().formatHex(encoded);
      assertThat(encoded)
          .as("degenerate key %s has the declared length", hex)
          .hasSize(kem.publicKeyLength());
      // Built directly, so that the test reaches encapsulate() even if publicKey() rejected it.
      PublicKey recipient = new PublicKey(kem.algId(), encoded);
      assertThatThrownBy(() -> kem.encapsulate(recipient))
          .as("encapsulating to degenerate recipient key %s", hex)
          .isInstanceOf(InvalidKeyException.class);
    }
  }

  @Test
  public void contract_decapsulateYieldsTheKnownAnswers() throws Exception {
    Kem kem = kem();
    List<KnownAnswer> answers = knownAnswers();

    assertThat(answers).as("knownAnswers() must name at least one vector").isNotEmpty();
    for (KnownAnswer answer : answers) {
      KeyPair recipient = kem.deriveKeyPair(answer.seed(), answer.label());

      assertThat(kem.decapsulate(recipient.privateKey(), answer.ciphertext()))
          .as("secret of ciphertext %s", HexFormat.of().formatHex(answer.ciphertext()))
          .isEqualTo(answer.sharedSecret());
    }
  }

  @Test
  public void contract_declaredLengthsMatchKeysCiphertextAndSecret() throws Exception {
    Kem kem = kem();
    KeyPair keys = kem.generateKeyPair();

    Encapsulation encapsulation = kem.encapsulate(keys.publicKey());

    assertThat(keys.algId()).isEqualTo(kem.algId());
    assertThat(keys.publicKey().bytes()).hasSize(kem.publicKeyLength());
    assertThat(keys.privateKey().bytes()).hasSize(kem.privateKeyLength());
    assertThat(encapsulation.ciphertext()).hasSize(kem.ciphertextLength());
    assertThat(encapsulation.sharedSecret()).hasSize(kem.sharedSecretLength());
  }

  @Test
  public void contract_decapsulateRecoversTheEncapsulatedSecret() throws Exception {
    Kem kem = kem();
    for (int i = 0; i < 10; i++) {
      KeyPair keys = kem.generateKeyPair();

      Encapsulation encapsulation = kem.encapsulate(keys.publicKey());

      assertThat(kem.decapsulate(keys.privateKey(), encapsulation.ciphertext()))
          .isEqualTo(encapsulation.sharedSecret());
    }
  }

  @Test
  public void contract_everyEncapsulationIsFresh() throws Exception {
    Kem kem = kem();
    KeyPair keys = kem.generateKeyPair();

    Encapsulation first = kem.encapsulate(keys.publicKey());
    Encapsulation second = kem.encapsulate(keys.publicKey());

    assertThat(second.ciphertext()).isNotEqualTo(first.ciphertext());
    assertThat(second.sharedSecret()).isNotEqualTo(first.sharedSecret());
  }

  @Test
  public void contract_aWrongKeyNeverYieldsTheSecret() throws Exception {
    Kem kem = kem();
    KeyPair keys = kem.generateKeyPair();
    KeyPair stranger = kem.generateKeyPair();
    Encapsulation encapsulation = kem.encapsulate(keys.publicKey());

    assertNeverTheSecret(kem, stranger.privateKey(), encapsulation.ciphertext(), encapsulation);
  }

  @Test
  public void contract_aModifiedCiphertextNeverYieldsTheSecret() throws Exception {
    Kem kem = kem();
    KeyPair keys = kem.generateKeyPair();
    Encapsulation encapsulation = kem.encapsulate(keys.publicKey());
    byte[] ciphertext = encapsulation.ciphertext();

    for (int i = 0; i < ciphertext.length; i += Math.max(1, ciphertext.length / 64)) {
      byte[] modified = ciphertext.clone();
      modified[i] ^= 0x01;
      assertNeverTheSecret(kem, keys.privateKey(), modified, encapsulation);
    }
  }

  @Test
  public void contract_aCiphertextOfTheWrongLengthIsRejected() throws Exception {
    Kem kem = kem();
    KeyPair keys = kem.generateKeyPair();
    byte[] ciphertext = kem.encapsulate(keys.publicKey()).ciphertext();

    assertThatThrownBy(
            () ->
                kem.decapsulate(
                    keys.privateKey(), Arrays.copyOf(ciphertext, ciphertext.length - 1)))
        .isInstanceOf(GeneralSecurityException.class);
    assertThatThrownBy(
            () ->
                kem.decapsulate(
                    keys.privateKey(), Arrays.copyOf(ciphertext, ciphertext.length + 1)))
        .isInstanceOf(GeneralSecurityException.class);
  }

  @Test
  public void contract_keyHandlesOfAnotherAlgorithmAreRejected() throws Exception {
    Kem kem = kem();
    KeyPair keys = kem.generateKeyPair();
    byte[] ciphertext = kem.encapsulate(keys.publicKey()).ciphertext();
    PublicKey foreignPublic = new PublicKey(FOREIGN_ALG_ID, keys.publicKey().bytes());
    PrivateKey foreignPrivate = new PrivateKey(FOREIGN_ALG_ID, keys.privateKey().bytes());

    assertThatThrownBy(() -> kem.encapsulate(foreignPublic))
        .isInstanceOf(InvalidKeyException.class);
    assertThatThrownBy(() -> kem.decapsulate(foreignPrivate, ciphertext))
        .isInstanceOf(InvalidKeyException.class);
  }

  @Test
  public void contract_deriveKeyPairIsDeterministicAndSeedDependent() throws Exception {
    Kem kem = kem();
    byte[] seed = new byte[kem.seedLength()];
    Arrays.fill(seed, (byte) 0x31);
    byte[] otherSeed = new byte[kem.seedLength()];
    Arrays.fill(otherSeed, (byte) 0x32);

    KeyPair first = kem.deriveKeyPair(seed, NO_LABEL);
    KeyPair second = kem.deriveKeyPair(seed.clone(), NO_LABEL);

    assertThat(second.publicKey()).isEqualTo(first.publicKey());
    assertThat(second.privateKey()).isEqualTo(first.privateKey());
    assertThat(kem.deriveKeyPair(otherSeed, NO_LABEL).publicKey()).isNotEqualTo(first.publicKey());
    assertThatThrownBy(() -> kem.deriveKeyPair(new byte[kem.seedLength() + 1], NO_LABEL))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  public void contract_publicKeyWrapsAnEncodingOfTheDeclaredLengthOnly() throws Exception {
    Kem kem = kem();
    KeyPair keys = kem.generateKeyPair();

    assertThat(kem.publicKey(keys.publicKey().bytes())).isEqualTo(keys.publicKey());
    assertThatThrownBy(() -> kem.publicKey(new byte[kem.publicKeyLength() + 1]))
        .isInstanceOf(InvalidKeyException.class);
  }

  /**
   * Either the KEM throws, or (implicit rejection) it returns a secret unrelated to the real one.
   */
  private static void assertNeverTheSecret(
      Kem kem, PrivateKey privateKey, byte[] ciphertext, Encapsulation encapsulation) {
    byte[] recovered;
    try {
      recovered = kem.decapsulate(privateKey, ciphertext);
    } catch (GeneralSecurityException e) {
      return;
    }
    assertThat(recovered).isNotEqualTo(encapsulation.sharedSecret());
  }
}
