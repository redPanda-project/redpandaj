package im.redpanda.crypto;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import java.security.InvalidKeyException;
import java.util.Arrays;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/**
 * Contract every {@link Signer} / {@link Verifier} pair must pass (SPEC-crypto-agility §8.3,
 * "Liskov"): round trip, wrong key fails, tampering with message or signature fails, declared
 * lengths, rejection of foreign key handles. Subclass it per implementation and add the
 * known-answer vectors of the algorithm there.
 */
public abstract class SignatureContract {

  /** An AlgId no real algorithm uses, for "handle of another algorithm" cases. */
  protected static final AlgId FOREIGN_ALG_ID = AlgId.of(0xFFFE);

  protected static final byte[] NO_LABEL = new byte[0];

  private static final byte[] MESSAGE =
      "redpanda contract message".getBytes(StandardCharsets.UTF_8);

  /** The signing half under test. */
  protected abstract Signer signer();

  /** The verifying half under test; same algorithm as {@link #signer()}. */
  protected abstract Verifier verifier();

  @Test
  public void contract_bothHalvesNameTheSameAlgorithmAndLengths() {
    assertThat(verifier().algId()).isEqualTo(signer().algId());
    assertThat(verifier().publicKeyLength()).isEqualTo(signer().publicKeyLength());
    assertThat(verifier().signatureLength()).isEqualTo(signer().signatureLength());
  }

  @Test
  public void contract_declaredLengthsMatchGeneratedKeysAndSignatures() throws Exception {
    Signer signer = signer();
    KeyPair keys = signer.generateKeyPair();

    assertThat(keys.algId()).isEqualTo(signer.algId());
    assertThat(keys.privateKey().algId()).isEqualTo(signer.algId());
    assertThat(keys.publicKey().algId()).isEqualTo(signer.algId());
    assertThat(keys.publicKey().bytes()).hasSize(signer.publicKeyLength());
    assertThat(keys.privateKey().bytes()).hasSize(signer.privateKeyLength());
    assertThat(signer.sign(keys.privateKey(), MESSAGE)).hasSize(signer.signatureLength());
    assertThat(signer.sign(keys.privateKey(), new byte[0])).hasSize(signer.signatureLength());
    assertThat(signer.sign(keys.privateKey(), new byte[5000])).hasSize(signer.signatureLength());
  }

  @Test
  public void contract_signaturesVerifyForMessagesOfAnyLength() throws Exception {
    Signer signer = signer();
    Verifier verifier = verifier();
    KeyPair keys = signer.generateKeyPair();

    for (int length : new int[] {0, 1, 31, 32, 33, 64, 1000, 5000}) {
      byte[] message = pattern(length);

      byte[] signature = signer.sign(keys.privateKey(), message);

      assertThat(verifier.verify(keys.publicKey(), message, signature))
          .as("message of %d bytes", length)
          .isTrue();
    }
  }

  @Test
  public void contract_signingDoesNotModifyTheMessage() throws Exception {
    byte[] message = MESSAGE.clone();

    signer().sign(signer().generateKeyPair().privateKey(), message);

    assertThat(message).isEqualTo(MESSAGE);
  }

  @Test
  public void contract_aDifferentKeyDoesNotVerify() throws Exception {
    Signer signer = signer();
    KeyPair keys = signer.generateKeyPair();
    KeyPair stranger = signer.generateKeyPair();

    byte[] signature = signer.sign(keys.privateKey(), MESSAGE);

    assertThat(verifier().verify(stranger.publicKey(), MESSAGE, signature)).isFalse();
  }

  @Test
  public void contract_aModifiedMessageDoesNotVerify() throws Exception {
    Signer signer = signer();
    Verifier verifier = verifier();
    KeyPair keys = signer.generateKeyPair();
    byte[] signature = signer.sign(keys.privateKey(), MESSAGE);

    for (int i = 0; i < MESSAGE.length; i++) {
      byte[] modified = MESSAGE.clone();
      modified[i] ^= 0x01;
      assertThat(verifier.verify(keys.publicKey(), modified, signature))
          .as("bit flipped in message byte %d", i)
          .isFalse();
    }
    assertThat(verifier.verify(keys.publicKey(), new byte[0], signature)).isFalse();
    assertThat(
            verifier.verify(
                keys.publicKey(), Arrays.copyOf(MESSAGE, MESSAGE.length + 1), signature))
        .isFalse();
  }

  @Test
  public void contract_aModifiedSignatureDoesNotVerify() throws Exception {
    Signer signer = signer();
    Verifier verifier = verifier();
    KeyPair keys = signer.generateKeyPair();
    byte[] signature = signer.sign(keys.privateKey(), MESSAGE);

    int[] positions = tamperedSignatureBytes(signature.length);
    assertThat(positions)
        .as("the sample covers the first and the last signature byte")
        .contains(0, signature.length - 1);
    assertThat(IntStream.of(positions).allMatch(i -> i >= 0 && i < signature.length))
        .as("the sample lies inside the signature")
        .isTrue();
    assertThat(IntStream.of(positions).distinct().count())
        .as("the sample has at least min(length, 256) distinct positions")
        .isGreaterThanOrEqualTo(Math.min(signature.length, 256));
    for (int i : positions) {
      byte[] modified = signature.clone();
      modified[i] ^= 0x01;
      assertThat(verifier.verify(keys.publicKey(), MESSAGE, modified))
          .as("bit flipped in signature byte %d", i)
          .isFalse();
    }
  }

  /**
   * The signature bytes {@link #contract_aModifiedSignatureDoesNotVerify()} flips a bit in: every
   * byte by default. An algorithm whose verification is too slow for one verification per byte of a
   * large signature may return a documented sample instead; it must contain the first and the last
   * byte and at least {@code min(signatureLength, 256)} distinct positions (step 07 review, finding
   * 3).
   */
  protected int[] tamperedSignatureBytes(int signatureLength) {
    return IntStream.range(0, signatureLength).toArray();
  }

  @Test
  public void contract_aSignatureOfTheWrongLengthIsFalseNotAnException() throws Exception {
    Signer signer = signer();
    Verifier verifier = verifier();
    KeyPair keys = signer.generateKeyPair();
    byte[] signature = signer.sign(keys.privateKey(), MESSAGE);

    assertThat(verifier.verify(keys.publicKey(), MESSAGE, null)).isFalse();
    assertThat(verifier.verify(keys.publicKey(), MESSAGE, new byte[0])).isFalse();
    assertThat(
            verifier.verify(
                keys.publicKey(), MESSAGE, Arrays.copyOf(signature, signature.length - 1)))
        .isFalse();
    assertThat(
            verifier.verify(
                keys.publicKey(), MESSAGE, Arrays.copyOf(signature, signature.length + 1)))
        .isFalse();
  }

  /**
   * {@code NodeId.verify} has no catch of its own: it relies on this for a {@code null} message.
   */
  @Test
  public void contract_aNullMessageIsFalseNotAnException() throws Exception {
    Signer signer = signer();
    KeyPair keys = signer.generateKeyPair();

    assertThat(verifier().verify(keys.publicKey(), null, signer.sign(keys.privateKey(), MESSAGE)))
        .isFalse();
    assertThat(
            verifier().verify(keys.publicKey(), null, signer.sign(keys.privateKey(), new byte[0])))
        .isFalse();
  }

  @Test
  public void contract_keyHandlesOfAnotherAlgorithmAreRejected() throws Exception {
    Signer signer = signer();
    KeyPair keys = signer.generateKeyPair();
    byte[] signature = signer.sign(keys.privateKey(), MESSAGE);
    PrivateKey foreignPrivate = new PrivateKey(FOREIGN_ALG_ID, keys.privateKey().bytes());
    PublicKey foreignPublic = new PublicKey(FOREIGN_ALG_ID, keys.publicKey().bytes());

    assertThatThrownBy(() -> signer.sign(foreignPrivate, MESSAGE))
        .isInstanceOf(InvalidKeyException.class);
    assertThat(verifier().verify(foreignPublic, MESSAGE, signature)).isFalse();
  }

  @Test
  public void contract_keyHandlesOfTheWrongLengthAreRejected() throws Exception {
    Signer signer = signer();
    KeyPair keys = signer.generateKeyPair();
    byte[] signature = signer.sign(keys.privateKey(), MESSAGE);
    PrivateKey shortPrivate =
        new PrivateKey(signer.algId(), Arrays.copyOf(keys.privateKey().bytes(), 5));
    PublicKey longPublic =
        new PublicKey(
            signer.algId(), Arrays.copyOf(keys.publicKey().bytes(), signer.publicKeyLength() + 1));

    assertThatThrownBy(() -> signer.sign(shortPrivate, MESSAGE))
        .isInstanceOf(InvalidKeyException.class);
    assertThat(verifier().verify(longPublic, MESSAGE, signature)).isFalse();
    assertThat(verifier().verify(null, MESSAGE, signature)).isFalse();
  }

  @Test
  public void contract_deriveKeyPairIsDeterministicAndSeedDependent() throws Exception {
    Signer signer = signer();
    byte[] seed = filled(signer.seedLength(), 0x21);
    byte[] otherSeed = filled(signer.seedLength(), 0x22);

    KeyPair first = signer.deriveKeyPair(seed, NO_LABEL);
    KeyPair second = signer.deriveKeyPair(seed.clone(), NO_LABEL);

    assertThat(second.publicKey()).isEqualTo(first.publicKey());
    assertThat(second.privateKey()).isEqualTo(first.privateKey());
    assertThat(signer.deriveKeyPair(otherSeed, NO_LABEL).publicKey())
        .isNotEqualTo(first.publicKey());
    assertThat(
            verifier()
                .verify(first.publicKey(), MESSAGE, signer.sign(second.privateKey(), MESSAGE)))
        .isTrue();
  }

  @Test
  public void contract_deriveKeyPairRejectsWrongSeedLengthAndNulls() {
    Signer signer = signer();

    assertThatThrownBy(() -> signer.deriveKeyPair(new byte[signer.seedLength() - 1], NO_LABEL))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> signer.deriveKeyPair(new byte[signer.seedLength() + 1], NO_LABEL))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> signer.deriveKeyPair(null, NO_LABEL))
        .isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> signer.deriveKeyPair(new byte[signer.seedLength()], null))
        .isInstanceOf(NullPointerException.class);
  }

  @Test
  public void contract_keyPairFromPrivateRebuildsTheSameKeyPair() throws Exception {
    Signer signer = signer();
    KeyPair generated = signer.generateKeyPair();

    KeyPair rebuilt = signer.keyPairFromPrivate(generated.privateKey().bytes());

    assertThat(rebuilt.publicKey()).isEqualTo(generated.publicKey());
    assertThat(rebuilt.privateKey()).isEqualTo(generated.privateKey());
    assertThatThrownBy(() -> signer.keyPairFromPrivate(new byte[signer.privateKeyLength() - 1]))
        .isInstanceOf(InvalidKeyException.class);
    assertThatThrownBy(() -> signer.keyPairFromPrivate(null))
        .isInstanceOf(InvalidKeyException.class);
  }

  @Test
  public void contract_publicKeyWrapsAValidEncodingOnly() throws Exception {
    Verifier verifier = verifier();
    KeyPair generated = signer().generateKeyPair();

    assertThat(verifier.publicKey(generated.publicKey().bytes())).isEqualTo(generated.publicKey());
    assertThatThrownBy(() -> verifier.publicKey(new byte[verifier.publicKeyLength() - 1]))
        .isInstanceOf(InvalidKeyException.class);
    assertThatThrownBy(() -> verifier.publicKey(new byte[verifier.publicKeyLength() + 1]))
        .isInstanceOf(InvalidKeyException.class);
    assertThatThrownBy(() -> verifier.publicKey(null)).isInstanceOf(InvalidKeyException.class);
  }

  /**
   * How many key generations and round trips {@link #contract_oneInstanceServesManyThreads()} runs
   * in parallel: 64 by default, at least 8. An algorithm with slow signing may lower it.
   */
  protected int concurrentRoundTrips() {
    return 64;
  }

  @Test
  public void contract_oneInstanceServesManyThreads() {
    Signer signer = signer();
    Verifier verifier = verifier();

    int roundTrips = concurrentRoundTrips();
    long verified =
        IntStream.range(0, roundTrips)
            .parallel()
            .filter(
                i -> {
                  try {
                    KeyPair keys = signer.generateKeyPair();
                    byte[] message = pattern(i);
                    return verifier.verify(
                        keys.publicKey(), message, signer.sign(keys.privateKey(), message));
                  } catch (InvalidKeyException e) {
                    return false;
                  }
                })
            .count();

    assertThat(roundTrips).isGreaterThanOrEqualTo(8);
    assertThat(verified).isEqualTo(roundTrips);
  }

  protected static byte[] filled(int length, int value) {
    byte[] bytes = new byte[length];
    Arrays.fill(bytes, (byte) value);
    return bytes;
  }

  private static byte[] pattern(int length) {
    byte[] bytes = new byte[length];
    for (int i = 0; i < length; i++) {
      bytes[i] = (byte) (i * 7 + 3);
    }
    return bytes;
  }
}
