package im.redpanda.crypto.provider.bc;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.Kdf;
import im.redpanda.crypto.KdfContract;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.Random;
import org.bouncycastle.crypto.digests.SHA256Digest;
import org.bouncycastle.crypto.generators.HKDFBytesGenerator;
import org.bouncycastle.crypto.params.HKDFParameters;
import org.junit.jupiter.api.Test;

/**
 * {@link BcHkdfSha256} against the {@link KdfContract} and the known-answer vectors of RFC 5869
 * Appendix A (test cases 1–3, the SHA-256 ones), checking PRK and OKM separately.
 */
class BcHkdfSha256Test extends KdfContract {

  private static final HexFormat HEX = HexFormat.of();

  private final BcHkdfSha256 hkdf = new BcHkdfSha256();

  @Override
  protected Kdf kdf() {
    return hkdf;
  }

  @Test
  void declaresTheRegistryRowOfHkdfSha256() {
    // SPEC-crypto-agility §2.2: 0x0401; RFC 5869 §2.3: L <= 255 * HashLen.
    assertThat(hkdf.algId()).isEqualTo(AlgId.of(0x0401));
    assertThat(hkdf.hashLength()).isEqualTo(32);
    assertThat(hkdf.maxExpandLength()).isEqualTo(255 * 32);
  }

  /** RFC 5869 A.1, test case 1: basic test case with SHA-256. */
  @Test
  void rfc5869_testCase1() {
    assertVector(
        "0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b",
        "000102030405060708090a0b0c",
        "f0f1f2f3f4f5f6f7f8f9",
        42,
        "077709362c2e32df0ddc3f0dc47bba6390b6c73bb50f9c3122ec844ad7c2b3e5",
        "3cb25f25faacd57a90434f64d0362f2a2d2d0a90cf1a5a4c5db02d56ecc4c5bf"
            + "34007208d5b887185865");
  }

  /** RFC 5869 A.2, test case 2: SHA-256 with longer inputs and outputs. */
  @Test
  void rfc5869_testCase2() {
    assertVector(
        range(0x00, 0x4f),
        range(0x60, 0xaf),
        range(0xb0, 0xff),
        82,
        "06a6b88c5853361a06104c9ceb35b45cef760014904671014a193f40c15fc244",
        "b11e398dc80327a1c8e7f78c596a49344f012eda2d4efad8a050cc4c19afa97c"
            + "59045a99cac7827271cb41c65e590e09da3275600c2f09b8367793a9aca3db71"
            + "cc30c58179ec3e87c14c01d5c1f3434f1d87");
  }

  /** RFC 5869 A.3, test case 3: SHA-256 with zero-length salt and info. */
  @Test
  void rfc5869_testCase3() {
    String ikm = "0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b";
    String prk = "19ef24a32c717b167f33a91d6f648bdf96596776afdb6377ac434c1c293ccb04";
    String okm =
        "8da4e775a563c18f715f802a063c5a31b8a11f5c5ee1879ec3454e5f3c738d2d" + "9d201395faa4b61a96c8";

    assertVector(ikm, "", "", 42, prk, okm);
    // "not provided" spelled as null gives the same result (RFC 5869 §2.2).
    assertThat(hkdf.extract(null, HEX.parseHex(ikm))).isEqualTo(HEX.parseHex(prk));
    assertThat(hkdf.expand(HEX.parseHex(prk), null, 42)).isEqualTo(HEX.parseHex(okm));
  }

  /** FIPS 180-4 example messages: SHA-256 of "abc" and of the empty string. */
  @Test
  void hash_isSha256() {
    assertThat(hkdf.hash("abc".getBytes(StandardCharsets.US_ASCII)))
        .isEqualTo(
            HEX.parseHex("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"));
    assertThat(hkdf.hash(new byte[0]))
        .isEqualTo(
            HEX.parseHex("e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"));
  }

  private void assertVector(
      String ikmHex, String saltHex, String infoHex, int length, String prkHex, String okmHex) {
    byte[] prk = hkdf.extract(HEX.parseHex(saltHex), HEX.parseHex(ikmHex));

    assertThat(prk).as("PRK").isEqualTo(HEX.parseHex(prkHex));
    // Expand from the published PRK, not from our own extract output, so the steps are independent.
    assertThat(hkdf.expand(HEX.parseHex(prkHex), HEX.parseHex(infoHex), length))
        .as("OKM")
        .isEqualTo(HEX.parseHex(okmHex));
  }

  /** The bytes {@code from..to} inclusive, as hex. */
  private static String range(int from, int to) {
    byte[] bytes = new byte[to - from + 1];
    for (int i = 0; i < bytes.length; i++) {
      bytes[i] = (byte) (from + i);
    }
    return HEX.formatHex(bytes);
  }

  /**
   * Independent expectation: the two port steps together are the one-shot HKDF of the library, for
   * every spelling of "no salt" and "no info" and for lengths from nothing to the maximum. This is
   * the call protocol 23 made before the ports existed ({@code hkdf(ikm, salt, info, length)} —
   * note the argument order of {@code extract(salt, ikm)}).
   */
  @Test
  void expandOfExtract_equalsTheOneShotHkdfOfTheLibrary_forEverySpellingOfSaltAndInfo() {
    Random random = new Random(0x4D53_4341L); // fixed seed: test data, not key material
    byte[][] salts = {
      null,
      new byte[0],
      new byte[32],
      bytes(random, 1),
      bytes(random, 13),
      bytes(random, 32),
      bytes(random, 100)
    };
    byte[][] infos = {
      null,
      new byte[0],
      "redpanda".getBytes(StandardCharsets.UTF_8),
      bytes(random, 1),
      bytes(random, 200)
    };
    int[] lengths = {0, 1, 12, 16, 31, 32, 33, 44, 64, 76, 100, 255 * 32};
    byte[][] ikms = {
      new byte[0], bytes(random, 1), bytes(random, 32), bytes(random, 64), bytes(random, 500)
    };

    for (byte[] ikm : ikms) {
      for (byte[] salt : salts) {
        for (byte[] info : infos) {
          for (int length : lengths) {
            HKDFBytesGenerator library = new HKDFBytesGenerator(new SHA256Digest());
            library.init(new HKDFParameters(ikm, salt, info));
            byte[] expected = new byte[length];
            library.generateBytes(expected, 0, length);

            assertThat(hkdf.expand(hkdf.extract(salt, ikm), info, length))
                .as(
                    "ikm %d bytes, salt %s, info %s, length %d",
                    ikm.length, describe(salt), describe(info), length)
                .isEqualTo(expected);
          }
        }
      }
    }
  }

  private static byte[] bytes(Random random, int length) {
    byte[] bytes = new byte[length];
    random.nextBytes(bytes);
    return bytes;
  }

  private static String describe(byte[] bytes) {
    return bytes == null ? "null" : bytes.length + " bytes";
  }
}
