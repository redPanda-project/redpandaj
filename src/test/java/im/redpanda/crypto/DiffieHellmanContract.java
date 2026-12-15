package im.redpanda.crypto;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.security.InvalidKeyException;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/**
 * Contract every {@link DiffieHellman} implementation must pass (SPEC-crypto-agility §8.3,
 * "Liskov"): round trip, wrong key, declared lengths, rejection of foreign key handles and of
 * degenerate peer keys. Subclass it per implementation and add the known-answer vectors of the
 * algorithm there.
 */
public abstract class DiffieHellmanContract {

  /** An AlgId no real algorithm uses, for "handle of another algorithm" cases. */
  protected static final AlgId FOREIGN_ALG_ID = AlgId.of(0xFFFE);

  protected static final byte[] NO_LABEL = new byte[0];

  /** The implementation under test. */
  protected abstract DiffieHellman dh();

  /**
   * Well-formed peer public key encodings ({@link DiffieHellman#publicKeyLength()} bytes each) that
   * {@link DiffieHellman#agree} must reject because they would force a shared secret independent of
   * our private key (for X25519: the small-order points of RFC 7748 §6.1 and their non-canonical
   * encodings). Must not be empty: every DH has such inputs, and an implementation that cannot name
   * them has not looked.
   */
  protected abstract List<byte[]> degeneratePeerKeys();

  @Test
  public void contract_agreeRejectsDegeneratePeerKeys() {
    DiffieHellman dh = dh();
    List<byte[]> degenerate = degeneratePeerKeys();

    assertThat(degenerate).as("degeneratePeerKeys() must name at least one key").isNotEmpty();
    for (byte[] encoded : degenerate) {
      String hex = HexFormat.of().formatHex(encoded);
      assertThat(encoded)
          .as("degenerate key %s has the declared length", hex)
          .hasSize(dh.publicKeyLength());
      // Built directly, so that the test reaches agree() even if publicKey() rejected it early.
      PublicKey peer = new PublicKey(dh.algId(), encoded);
      for (int i = 0; i < 5; i++) {
        PrivateKey ours = dh.generateKeyPair().privateKey();
        assertThatThrownBy(() -> dh.agree(ours, peer))
            .as("degenerate peer key %s must never reach the KDF", hex)
            .isInstanceOf(InvalidKeyException.class);
      }
    }
  }

  @Test
  public void contract_declaredLengthsMatchGeneratedKeysAndSharedSecret() throws Exception {
    DiffieHellman dh = dh();
    KeyPair ours = dh.generateKeyPair();
    KeyPair theirs = dh.generateKeyPair();

    assertThat(ours.algId()).isEqualTo(dh.algId());
    assertThat(ours.privateKey().algId()).isEqualTo(dh.algId());
    assertThat(ours.publicKey().algId()).isEqualTo(dh.algId());
    assertThat(ours.publicKey().bytes()).hasSize(dh.publicKeyLength());
    assertThat(ours.privateKey().bytes()).hasSize(dh.privateKeyLength());
    assertThat(dh.agree(ours.privateKey(), theirs.publicKey())).hasSize(dh.sharedSecretLength());
  }

  @Test
  public void contract_bothSidesAgreeOnTheSameSecret() throws Exception {
    DiffieHellman dh = dh();
    for (int i = 0; i < 20; i++) {
      KeyPair ours = dh.generateKeyPair();
      KeyPair theirs = dh.generateKeyPair();

      assertThat(dh.agree(ours.privateKey(), theirs.publicKey()))
          .isEqualTo(dh.agree(theirs.privateKey(), ours.publicKey()));
    }
  }

  @Test
  public void contract_aDifferentKeyGivesADifferentSecret() throws Exception {
    DiffieHellman dh = dh();
    KeyPair ours = dh.generateKeyPair();
    KeyPair theirs = dh.generateKeyPair();
    KeyPair stranger = dh.generateKeyPair();

    byte[] shared = dh.agree(ours.privateKey(), theirs.publicKey());

    assertThat(dh.agree(ours.privateKey(), stranger.publicKey())).isNotEqualTo(shared);
    assertThat(dh.agree(stranger.privateKey(), theirs.publicKey())).isNotEqualTo(shared);
  }

  @Test
  public void contract_generatedKeyPairsDiffer() {
    DiffieHellman dh = dh();

    assertThat(dh.generateKeyPair().publicKey()).isNotEqualTo(dh.generateKeyPair().publicKey());
  }

  @Test
  public void contract_deriveKeyPairIsDeterministicAndSeedDependent() {
    DiffieHellman dh = dh();
    byte[] seed = filled(dh.seedLength(), 0x11);
    byte[] otherSeed = filled(dh.seedLength(), 0x12);

    KeyPair first = dh.deriveKeyPair(seed, NO_LABEL);
    KeyPair second = dh.deriveKeyPair(seed.clone(), NO_LABEL);

    assertThat(second.publicKey()).isEqualTo(first.publicKey());
    assertThat(second.privateKey()).isEqualTo(first.privateKey());
    assertThat(first.publicKey().bytes()).hasSize(dh.publicKeyLength());
    assertThat(first.privateKey().bytes()).hasSize(dh.privateKeyLength());
    assertThat(dh.deriveKeyPair(otherSeed, NO_LABEL).publicKey()).isNotEqualTo(first.publicKey());
    assertThat(seed).as("the seed is not modified").isEqualTo(filled(dh.seedLength(), 0x11));
  }

  @Test
  public void contract_deriveKeyPairRejectsWrongSeedLengthAndNulls() {
    DiffieHellman dh = dh();

    assertThatThrownBy(() -> dh.deriveKeyPair(new byte[dh.seedLength() - 1], NO_LABEL))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> dh.deriveKeyPair(new byte[dh.seedLength() + 1], NO_LABEL))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> dh.deriveKeyPair(null, NO_LABEL))
        .isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> dh.deriveKeyPair(new byte[dh.seedLength()], null))
        .isInstanceOf(NullPointerException.class);
  }

  @Test
  public void contract_keyPairFromPrivateRebuildsTheSameKeyPair() throws Exception {
    DiffieHellman dh = dh();
    KeyPair generated = dh.generateKeyPair();

    KeyPair rebuilt = dh.keyPairFromPrivate(generated.privateKey().bytes());

    assertThat(rebuilt.publicKey()).isEqualTo(generated.publicKey());
    assertThat(rebuilt.privateKey()).isEqualTo(generated.privateKey());
  }

  @Test
  public void contract_keyPairFromPrivateRejectsWrongLength() {
    DiffieHellman dh = dh();

    assertThatThrownBy(() -> dh.keyPairFromPrivate(new byte[dh.privateKeyLength() - 1]))
        .isInstanceOf(InvalidKeyException.class);
    assertThatThrownBy(() -> dh.keyPairFromPrivate(new byte[dh.privateKeyLength() + 1]))
        .isInstanceOf(InvalidKeyException.class);
    assertThatThrownBy(() -> dh.keyPairFromPrivate(null)).isInstanceOf(InvalidKeyException.class);
  }

  @Test
  public void contract_publicKeyWrapsAnEncodingOfTheDeclaredLengthOnly() throws Exception {
    DiffieHellman dh = dh();
    KeyPair generated = dh.generateKeyPair();

    assertThat(dh.publicKey(generated.publicKey().bytes())).isEqualTo(generated.publicKey());
    assertThatThrownBy(() -> dh.publicKey(new byte[dh.publicKeyLength() - 1]))
        .isInstanceOf(InvalidKeyException.class);
    assertThatThrownBy(() -> dh.publicKey(new byte[dh.publicKeyLength() + 1]))
        .isInstanceOf(InvalidKeyException.class);
    assertThatThrownBy(() -> dh.publicKey(null)).isInstanceOf(InvalidKeyException.class);
  }

  @Test
  public void contract_agreeRejectsKeyHandlesOfAnotherAlgorithm() {
    DiffieHellman dh = dh();
    KeyPair ours = dh.generateKeyPair();
    KeyPair theirs = dh.generateKeyPair();
    PrivateKey foreignPrivate = new PrivateKey(FOREIGN_ALG_ID, ours.privateKey().bytes());
    PublicKey foreignPublic = new PublicKey(FOREIGN_ALG_ID, theirs.publicKey().bytes());

    assertThatThrownBy(() -> dh.agree(foreignPrivate, theirs.publicKey()))
        .isInstanceOf(InvalidKeyException.class);
    assertThatThrownBy(() -> dh.agree(ours.privateKey(), foreignPublic))
        .isInstanceOf(InvalidKeyException.class);
  }

  @Test
  public void contract_agreeRejectsKeyHandlesOfTheWrongLength() {
    DiffieHellman dh = dh();
    KeyPair ours = dh.generateKeyPair();
    KeyPair theirs = dh.generateKeyPair();
    PrivateKey shortPrivate =
        new PrivateKey(dh.algId(), Arrays.copyOf(ours.privateKey().bytes(), 5));
    PublicKey longPublic =
        new PublicKey(
            dh.algId(), Arrays.copyOf(theirs.publicKey().bytes(), dh.publicKeyLength() + 1));

    assertThatThrownBy(() -> dh.agree(shortPrivate, theirs.publicKey()))
        .isInstanceOf(InvalidKeyException.class);
    assertThatThrownBy(() -> dh.agree(ours.privateKey(), longPublic))
        .isInstanceOf(InvalidKeyException.class);
  }

  @Test
  public void contract_oneInstanceServesManyThreads() {
    DiffieHellman dh = dh();

    long agreed =
        IntStream.range(0, 64)
            .parallel()
            .filter(
                i -> {
                  try {
                    KeyPair ours = dh.generateKeyPair();
                    KeyPair theirs = dh.generateKeyPair();
                    return Arrays.equals(
                        dh.agree(ours.privateKey(), theirs.publicKey()),
                        dh.agree(theirs.privateKey(), ours.publicKey()));
                  } catch (InvalidKeyException e) {
                    return false;
                  }
                })
            .count();

    assertThat(agreed).isEqualTo(64);
  }

  protected static byte[] filled(int length, int value) {
    byte[] bytes = new byte[length];
    Arrays.fill(bytes, (byte) value);
    return bytes;
  }
}
