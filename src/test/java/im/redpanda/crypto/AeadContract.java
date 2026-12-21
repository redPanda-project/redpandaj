package im.redpanda.crypto;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.InvalidKeyException;
import java.util.Arrays;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/**
 * Contract every {@link Aead} implementation must pass (SPEC-crypto-agility §8.3, "Liskov"): round
 * trip, wrong key fails, tampering with ciphertext, tag, associated data or nonce fails, declared
 * lengths. Subclass it per implementation and add the known-answer vectors of the algorithm there.
 */
public abstract class AeadContract {

  private static final byte[] PLAINTEXT =
      "redpanda contract plaintext, longer than one block".getBytes(StandardCharsets.UTF_8);
  private static final byte[] AAD = "associated data".getBytes(StandardCharsets.UTF_8);

  /** The implementation under test. */
  protected abstract Aead aead();

  @Test
  public void contract_sealAddsExactlyTheDeclaredTagLength() throws Exception {
    Aead aead = aead();

    for (int length : new int[] {0, 1, 15, 16, 17, 1000}) {
      assertThat(aead.seal(key(1), nonce(1), new byte[length], AAD))
          .as("plaintext of %d bytes", length)
          .hasSize(length + aead.tagLength());
    }
  }

  @Test
  public void contract_openReturnsWhatWasSealed() throws Exception {
    Aead aead = aead();

    for (int length : new int[] {0, 1, 15, 16, 17, 1000}) {
      byte[] plaintext = pattern(length);
      for (byte[] aad : new byte[][] {null, new byte[0], AAD}) {
        byte[] sealed = aead.seal(key(1), nonce(1), plaintext, aad);

        assertThat(aead.open(key(1), nonce(1), sealed, aad)).isEqualTo(plaintext);
      }
    }
  }

  @Test
  public void contract_sealIsDeterministicAndDoesNotModifyItsInputs() throws Exception {
    Aead aead = aead();
    byte[] key = key(1);
    byte[] nonce = nonce(1);
    byte[] plaintext = PLAINTEXT.clone();
    byte[] aad = AAD.clone();

    byte[] first = aead.seal(key, nonce, plaintext, aad);
    byte[] second = aead.seal(key, nonce, plaintext, aad);

    assertThat(second).isEqualTo(first);
    assertThat(key).isEqualTo(key(1));
    assertThat(nonce).isEqualTo(nonce(1));
    assertThat(plaintext).isEqualTo(PLAINTEXT);
    assertThat(aad).isEqualTo(AAD);
  }

  @Test
  public void contract_nullAndEmptyAssociatedDataAreTheSame() throws Exception {
    Aead aead = aead();

    byte[] sealedWithNull = aead.seal(key(1), nonce(1), PLAINTEXT, null);

    assertThat(aead.seal(key(1), nonce(1), PLAINTEXT, new byte[0])).isEqualTo(sealedWithNull);
    assertThat(aead.open(key(1), nonce(1), sealedWithNull, new byte[0])).isEqualTo(PLAINTEXT);
  }

  @Test
  public void contract_ciphertextDependsOnKeyNonceAndPlaintext() throws Exception {
    Aead aead = aead();
    byte[] sealed = aead.seal(key(1), nonce(1), PLAINTEXT, AAD);

    assertThat(aead.seal(key(2), nonce(1), PLAINTEXT, AAD)).isNotEqualTo(sealed);
    assertThat(aead.seal(key(1), nonce(2), PLAINTEXT, AAD)).isNotEqualTo(sealed);
    assertThat(Arrays.copyOf(sealed, PLAINTEXT.length))
        .as("the plaintext is actually encrypted")
        .isNotEqualTo(PLAINTEXT);
  }

  @Test
  public void contract_aWrongKeyFailsAuthentication() throws Exception {
    Aead aead = aead();
    byte[] sealed = aead.seal(key(1), nonce(1), PLAINTEXT, AAD);

    assertThatThrownBy(() -> aead.open(key(2), nonce(1), sealed, AAD))
        .isInstanceOf(AeadAuthenticationException.class);
  }

  @Test
  public void contract_aWrongNonceFailsAuthentication() throws Exception {
    Aead aead = aead();
    byte[] sealed = aead.seal(key(1), nonce(1), PLAINTEXT, AAD);

    assertThatThrownBy(() -> aead.open(key(1), nonce(2), sealed, AAD))
        .isInstanceOf(AeadAuthenticationException.class);
  }

  @Test
  public void contract_modifiedAssociatedDataFailsAuthentication() throws Exception {
    Aead aead = aead();
    byte[] sealed = aead.seal(key(1), nonce(1), PLAINTEXT, AAD);
    byte[] modified = AAD.clone();
    modified[0] ^= 0x01;

    for (byte[] wrongAad :
        new byte[][] {modified, null, new byte[0], Arrays.copyOf(AAD, AAD.length - 1)}) {
      assertThatThrownBy(() -> aead.open(key(1), nonce(1), sealed, wrongAad))
          .isInstanceOf(AeadAuthenticationException.class);
    }
    byte[] sealedWithoutAad = aead.seal(key(1), nonce(1), PLAINTEXT, null);
    assertThatThrownBy(() -> aead.open(key(1), nonce(1), sealedWithoutAad, AAD))
        .isInstanceOf(AeadAuthenticationException.class);
  }

  @Test
  public void contract_everyModifiedCiphertextOrTagByteFailsAuthentication() throws Exception {
    Aead aead = aead();
    byte[] sealed = aead.seal(key(1), nonce(1), PLAINTEXT, AAD);

    for (int i = 0; i < sealed.length; i++) {
      byte[] modified = sealed.clone();
      modified[i] ^= 0x01;
      String where = i < PLAINTEXT.length ? "ciphertext" : "tag";
      assertThatThrownBy(() -> aead.open(key(1), nonce(1), modified, AAD))
          .as("bit flipped in %s (byte %d)", where, i)
          .isInstanceOf(AeadAuthenticationException.class);
    }
  }

  @Test
  public void contract_truncatedOrExtendedInputFailsAuthentication() throws Exception {
    Aead aead = aead();
    byte[] sealed = aead.seal(key(1), nonce(1), PLAINTEXT, AAD);

    for (int length : new int[] {0, 1, aead.tagLength() - 1, aead.tagLength(), sealed.length - 1}) {
      byte[] truncated = Arrays.copyOf(sealed, length);
      assertThatThrownBy(() -> aead.open(key(1), nonce(1), truncated, AAD))
          .as("input cut to %d bytes", length)
          .isInstanceOf(AeadAuthenticationException.class);
    }
    byte[] extended = Arrays.copyOf(sealed, sealed.length + 1);
    assertThatThrownBy(() -> aead.open(key(1), nonce(1), extended, AAD))
        .isInstanceOf(AeadAuthenticationException.class);
  }

  @Test
  public void contract_aKeyOfTheWrongLengthIsRejected() {
    Aead aead = aead();

    for (int length : new int[] {0, aead.keyLength() - 1, aead.keyLength() + 1, 16, 24}) {
      if (length == aead.keyLength()) {
        continue;
      }
      byte[] wrongKey = new byte[length];
      assertThatThrownBy(() -> aead.seal(wrongKey, nonce(1), PLAINTEXT, AAD))
          .as("key of %d bytes", length)
          .isInstanceOf(InvalidKeyException.class);
      assertThatThrownBy(() -> aead.open(wrongKey, nonce(1), new byte[64], AAD))
          .as("key of %d bytes", length)
          .isInstanceOf(InvalidKeyException.class);
    }
    assertThatThrownBy(() -> aead.seal(null, nonce(1), PLAINTEXT, AAD))
        .isInstanceOf(InvalidKeyException.class);
  }

  @Test
  public void contract_aNonceOfTheWrongLengthIsRejected() {
    Aead aead = aead();

    for (int length : new int[] {0, aead.nonceLength() - 1, aead.nonceLength() + 1}) {
      byte[] wrongNonce = new byte[length];
      assertThatThrownBy(() -> aead.seal(key(1), wrongNonce, PLAINTEXT, AAD))
          .as("nonce of %d bytes", length)
          .isInstanceOf(GeneralSecurityException.class)
          .isNotInstanceOf(AeadAuthenticationException.class);
      assertThatThrownBy(() -> aead.open(key(1), wrongNonce, new byte[64], AAD))
          .as("nonce of %d bytes", length)
          .isInstanceOf(GeneralSecurityException.class)
          .isNotInstanceOf(AeadAuthenticationException.class);
    }
  }

  @Test
  public void contract_oneInstanceServesManyThreads() {
    Aead aead = aead();

    long opened =
        IntStream.range(0, 256)
            .parallel()
            .filter(
                i -> {
                  try {
                    byte[] plaintext = pattern(i);
                    byte[] sealed = aead.seal(key(i), nonce(i), plaintext, AAD);
                    return Arrays.equals(aead.open(key(i), nonce(i), sealed, AAD), plaintext);
                  } catch (GeneralSecurityException e) {
                    return false;
                  }
                })
            .count();

    assertThat(opened).isEqualTo(256);
  }

  /** A key of the declared length, different for every {@code variant}. */
  protected byte[] key(int variant) {
    byte[] key = new byte[aead().keyLength()];
    for (int i = 0; i < key.length; i++) {
      key[i] = (byte) (i * 5 + variant);
    }
    return key;
  }

  /** A nonce of the declared length, different for every {@code variant}. */
  protected byte[] nonce(int variant) {
    byte[] nonce = new byte[aead().nonceLength()];
    for (int i = 0; i < nonce.length; i++) {
      nonce[i] = (byte) (i * 3 + variant);
    }
    return nonce;
  }

  private static byte[] pattern(int length) {
    byte[] bytes = new byte[length];
    for (int i = 0; i < length; i++) {
      bytes[i] = (byte) (i * 7 + 3);
    }
    return bytes;
  }
}
