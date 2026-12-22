package im.redpanda.crypto.provider.bc;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.Digest;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import org.junit.jupiter.api.Test;

/**
 * {@link BcSha256} and {@link BcSha512} against the FIPS 180-4 example messages (NIST CSRC
 * examples): the empty string, "abc", the 448-bit and the 896-bit message.
 */
class BcDigestTest {

  private static final HexFormat HEX = HexFormat.of();

  private static final String M448 = "abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq";
  private static final String M896 =
      "abcdefghbcdefghicdefghijdefghijkefghijklfghijklmghijklmnhijklmnoijklmnopjklmnopqklmnopqr"
          + "lmnopqrsmnopqrstnopqrstu";

  private final BcSha256 sha256 = new BcSha256();
  private final BcSha512 sha512 = new BcSha512();

  @Test
  void declaresTheRegistryRows() {
    assertThat(sha256.algId()).isEqualTo(AlgId.of(0x0501));
    assertThat(sha256.length()).isEqualTo(32);
    assertThat(sha512.algId()).isEqualTo(AlgId.of(0x0502));
    assertThat(sha512.length()).isEqualTo(64);
  }

  @Test
  void sha256KnownAnswers() {
    assertHash(sha256, "", "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855");
    assertHash(sha256, "abc", "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
    assertHash(sha256, M448, "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1");
    assertHash(sha256, M896, "cf5b16a778af8380036ce59e7b0492370b249b11e8f07a51afac45037afee9d1");
  }

  @Test
  void sha512KnownAnswers() {
    assertHash(
        sha512,
        "",
        "cf83e1357eefb8bdf1542850d66d8007d620e4050b5715dc83f4a921d36ce9ce"
            + "47d0d13c5d85f2b0ff8318d2877eec2f63b931bd47417a81a538327af927da3e");
    assertHash(
        sha512,
        "abc",
        "ddaf35a193617abacc417349ae20413112e6fa4e89a97ea20a9eeee64b55d39a"
            + "2192992a274fc1a836ba3c23a3feebbd454d4423643ce80e2a9ac94fa54ca49f");
    assertHash(
        sha512,
        M448,
        "204a8fc6dda82f0a0ced7beb8e08a41657c16ef468b228a8279be331a703c335"
            + "96fd15c13b1b07f9aa1d3bea57789ca031ad85c7a71dd70354ec631238ca3445");
    assertHash(
        sha512,
        M896,
        "8e959b75dae313da8cf4f72814fc143f8f7779c6eb9f7fa17299aeadb6889018"
            + "501d289e4900f7e4331b99dec4b5433ac7d329eeb6dd26545e96e55b874be909");
  }

  @Test
  void neitherKeepsNorAliasesTheInput() {
    for (Digest digest : new Digest[] {sha256, sha512}) {
      byte[] input = "abc".getBytes(StandardCharsets.US_ASCII);
      byte[] first = digest.hash(input);
      assertThat(first).hasSize(digest.length()).isNotSameAs(input);
      assertThat(input).isEqualTo("abc".getBytes(StandardCharsets.US_ASCII));
      input[0] = 'x';
      first[0] ^= 1;
      assertThat(digest.hash("abc".getBytes(StandardCharsets.US_ASCII)))
          .isNotEqualTo(first)
          .isNotSameAs(digest.hash("abc".getBytes(StandardCharsets.US_ASCII)));
    }
  }

  private static void assertHash(Digest digest, String message, String expectedHex) {
    byte[] out = digest.hash(message.getBytes(StandardCharsets.US_ASCII));
    assertThat(out).hasSize(digest.length()).isEqualTo(HEX.parseHex(expectedHex));
  }
}
