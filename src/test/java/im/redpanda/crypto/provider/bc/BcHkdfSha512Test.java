package im.redpanda.crypto.provider.bc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.Kdf;
import im.redpanda.crypto.KdfContract;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.List;
import java.util.Random;
import org.bouncycastle.crypto.digests.SHA512Digest;
import org.bouncycastle.crypto.generators.HKDFBytesGenerator;
import org.bouncycastle.crypto.params.HKDFParameters;
import org.junit.jupiter.api.Test;

/**
 * {@link BcHkdfSha512} against the {@link KdfContract}, the Wycheproof vectors {@code
 * hkdf_sha512_test.json} (RFC 5869 has no SHA-512 vectors) and the FIPS 180-4 example messages for
 * {@link BcHkdfSha512#hash}.
 */
class BcHkdfSha512Test extends KdfContract {

  private static final HexFormat HEX = HexFormat.of();

  private final BcHkdfSha512 hkdf = new BcHkdfSha512();

  @Override
  protected Kdf kdf() {
    return hkdf;
  }

  @Test
  void declaresTheRegistryRowOfHkdfSha512() {
    // SPEC-crypto-agility §2.2: 0x0402; RFC 5869 §2.3: L <= 255 * HashLen.
    assertThat(hkdf.algId()).isEqualTo(AlgId.of(0x0402));
    assertThat(hkdf.hashLength()).isEqualTo(64);
    assertThat(hkdf.maxExpandLength()).isEqualTo(255 * 64);
  }

  /**
   * Every Wycheproof case through the two port steps: a valid case derives its OKM, an invalid one
   * (all of them ask for more than 255 * 64 bytes) is rejected by the length check of expand.
   */
  @Test
  void wycheproof_hkdfSha512() {
    List<WycheproofVectors.TestCase> cases = WycheproofVectors.load("hkdf_sha512_test.json");
    int valid = 0;
    int invalid = 0;

    for (WycheproofVectors.TestCase tc : cases) {
      byte[] prk = hkdf.extract(HEX.parseHex(tc.string("salt")), HEX.parseHex(tc.string("ikm")));
      byte[] info = HEX.parseHex(tc.string("info"));
      int size = tc.test().get("size").getAsInt();

      assertThat(prk).as("%s PRK length", tc).hasSize(64);
      if (tc.result().equals("valid")) {
        assertThat(hkdf.expand(prk, info, size))
            .as("%s", tc)
            .isEqualTo(HEX.parseHex(tc.string("okm")));
        valid++;
      } else {
        assertThat(tc.result()).as("%s", tc).isEqualTo("invalid");
        assertThatThrownBy(() -> hkdf.expand(prk, info, size))
            .as("%s", tc)
            .isInstanceOf(IllegalArgumentException.class);
        invalid++;
      }
    }

    // Counts of the committed file (C2SP/wycheproof testvectors_v1, see the README there).
    assertThat(new int[] {valid, invalid}).containsExactly(80, 3);
  }

  /** FIPS 180-4 example messages (NIST CSRC examples): SHA-512 of "abc" and of the empty string. */
  @Test
  void hash_isSha512() {
    assertThat(hkdf.hash("abc".getBytes(StandardCharsets.US_ASCII)))
        .isEqualTo(
            HEX.parseHex(
                "ddaf35a193617abacc417349ae20413112e6fa4e89a97ea20a9eeee64b55d39a"
                    + "2192992a274fc1a836ba3c23a3feebbd454d4423643ce80e2a9ac94fa54ca49f"));
    assertThat(hkdf.hash(new byte[0]))
        .isEqualTo(
            HEX.parseHex(
                "cf83e1357eefb8bdf1542850d66d8007d620e4050b5715dc83f4a921d36ce9ce"
                    + "47d0d13c5d85f2b0ff8318d2877eec2f63b931bd47417a81a538327af927da3e"));
  }

  /**
   * Independent expectation: the two port steps together are the one-shot HKDF of the library, for
   * every spelling of "no salt" and "no info" and for lengths from nothing to the maximum.
   */
  @Test
  void expandOfExtract_equalsTheOneShotHkdfOfTheLibrary_forEverySpellingOfSaltAndInfo() {
    Random random = new Random(0x4D53_4341L); // fixed seed: test data, not key material
    byte[][] salts = {
      null, new byte[0], new byte[64], bytes(random, 1), bytes(random, 64), bytes(random, 200)
    };
    byte[][] infos = {
      null, new byte[0], "redpanda".getBytes(StandardCharsets.UTF_8), bytes(random, 200)
    };
    int[] lengths = {0, 1, 32, 63, 64, 65, 128, 255 * 64};
    byte[][] ikms = {new byte[0], bytes(random, 32), bytes(random, 129)};

    for (byte[] ikm : ikms) {
      for (byte[] salt : salts) {
        for (byte[] info : infos) {
          for (int length : lengths) {
            HKDFBytesGenerator library = new HKDFBytesGenerator(new SHA512Digest());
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
