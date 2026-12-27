package im.redpanda.crypto;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/**
 * Contract every {@link Kdf} implementation must pass (SPEC-crypto-agility §8.3, "Liskov"):
 * declared lengths, determinism, sensitivity to every input, the salt and info conventions.
 * Subclass it per implementation and add the known-answer vectors of the algorithm there.
 */
public abstract class KdfContract {

  private static final byte[] IKM = "input key material".getBytes(StandardCharsets.UTF_8);
  private static final byte[] SALT = "salt".getBytes(StandardCharsets.UTF_8);
  private static final byte[] INFO = "info".getBytes(StandardCharsets.UTF_8);

  /** The implementation under test. */
  protected abstract Kdf kdf();

  @Test
  public void contract_extractAndHashHaveTheDeclaredLength() {
    Kdf kdf = kdf();

    assertThat(kdf.extract(SALT, IKM)).hasSize(kdf.hashLength());
    assertThat(kdf.extract(null, IKM)).hasSize(kdf.hashLength());
    assertThat(kdf.hash(IKM)).hasSize(kdf.hashLength());
    assertThat(kdf.hash(new byte[0])).hasSize(kdf.hashLength());
    assertThat(kdf.maxExpandLength()).isGreaterThanOrEqualTo(kdf.hashLength());
  }

  @Test
  public void contract_expandReturnsExactlyTheRequestedLength() {
    Kdf kdf = kdf();
    byte[] prk = kdf.extract(SALT, IKM);

    for (int length :
        new int[] {
          0, 1, kdf.hashLength() - 1, kdf.hashLength(), kdf.hashLength() + 1, kdf.maxExpandLength()
        }) {
      assertThat(kdf.expand(prk, INFO, length)).as("length %d", length).hasSize(length);
    }
  }

  @Test
  public void contract_expandRejectsLengthsOutOfRange() {
    Kdf kdf = kdf();
    byte[] prk = kdf.extract(SALT, IKM);

    assertThatThrownBy(() -> kdf.expand(prk, INFO, kdf.maxExpandLength() + 1))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> kdf.expand(prk, INFO, -1))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  public void contract_aShorterOutputIsAPrefixOfALongerOne() {
    Kdf kdf = kdf();
    byte[] prk = kdf.extract(SALT, IKM);

    byte[] longOutput = kdf.expand(prk, INFO, 3 * kdf.hashLength() + 5);

    assertThat(kdf.expand(prk, INFO, kdf.hashLength() + 1))
        .isEqualTo(Arrays.copyOf(longOutput, kdf.hashLength() + 1));
  }

  @Test
  public void contract_everythingIsDeterministicAndLeavesInputsAlone() {
    Kdf kdf = kdf();
    byte[] salt = SALT.clone();
    byte[] ikm = IKM.clone();
    byte[] info = INFO.clone();

    byte[] prk = kdf.extract(salt, ikm);
    byte[] prkCopy = prk.clone();
    byte[] okm = kdf.expand(prk, info, 64);

    assertThat(kdf.extract(salt, ikm)).isEqualTo(prk);
    assertThat(kdf.expand(prk, info, 64)).isEqualTo(okm);
    assertThat(kdf.hash(ikm)).isEqualTo(kdf.hash(ikm));
    assertThat(salt).isEqualTo(SALT);
    assertThat(ikm).isEqualTo(IKM);
    assertThat(info).isEqualTo(INFO);
    assertThat(prk).isEqualTo(prkCopy);
  }

  @Test
  public void contract_outputDependsOnEveryInput() {
    Kdf kdf = kdf();
    byte[] prk = kdf.extract(SALT, IKM);
    byte[] okm = kdf.expand(prk, INFO, 64);
    byte[] otherPrk = prk.clone();
    otherPrk[0] ^= 0x01;

    assertThat(kdf.extract("pepper".getBytes(StandardCharsets.UTF_8), IKM)).isNotEqualTo(prk);
    assertThat(kdf.extract(SALT, "other".getBytes(StandardCharsets.UTF_8))).isNotEqualTo(prk);
    assertThat(kdf.extract(null, IKM)).isNotEqualTo(prk);
    assertThat(kdf.expand(prk, "other".getBytes(StandardCharsets.UTF_8), 64)).isNotEqualTo(okm);
    assertThat(kdf.expand(otherPrk, INFO, 64)).isNotEqualTo(okm);
    assertThat(kdf.hash("other".getBytes(StandardCharsets.UTF_8))).isNotEqualTo(kdf.hash(IKM));
  }

  @Test
  public void contract_nullEmptyAndAllZeroSaltAreTheSame() {
    Kdf kdf = kdf();

    byte[] withNull = kdf.extract(null, IKM);

    assertThat(kdf.extract(new byte[0], IKM)).isEqualTo(withNull);
    assertThat(kdf.extract(new byte[kdf.hashLength()], IKM)).isEqualTo(withNull);
  }

  @Test
  public void contract_nullAndEmptyInfoAreTheSame() {
    Kdf kdf = kdf();
    byte[] prk = kdf.extract(SALT, IKM);

    assertThat(kdf.expand(prk, new byte[0], 64)).isEqualTo(kdf.expand(prk, null, 64));
    assertThat(kdf.expand(prk, INFO, 64)).isNotEqualTo(kdf.expand(prk, null, 64));
  }

  @Test
  public void contract_oneInstanceServesManyThreads() {
    Kdf kdf = kdf();
    byte[] expectedPrk = kdf.extract(SALT, IKM);
    byte[] expectedOkm = kdf.expand(expectedPrk, INFO, 100);
    byte[] expectedHash = kdf.hash(IKM);

    long matching =
        IntStream.range(0, 256)
            .parallel()
            .filter(
                i -> {
                  byte[] prk = kdf.extract(SALT, IKM);
                  return Arrays.equals(prk, expectedPrk)
                      && Arrays.equals(kdf.expand(prk, INFO, 100), expectedOkm)
                      && Arrays.equals(kdf.hash(IKM), expectedHash);
                })
            .count();

    assertThat(matching).isEqualTo(256);
  }
}
