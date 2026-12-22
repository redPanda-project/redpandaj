package im.redpanda.identity;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.suite.Protocol23Suites;
import im.redpanda.identity.crypt.Sha256Hash;
import java.security.SecureRandom;
import java.util.HexFormat;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * {@link NodeId#fromSeed} stays byte-identical now that its seed expansion (SHA-256 of the seed
 * into the X25519 encryption key) is a fixed purpose of the crypto registry instead of a hash that
 * {@code identity} names itself (T216). The OH announce and channel records derive their NodeId
 * from a seed, so a changed expansion would change the encryption key of every such record.
 */
class NodeIdSeedExpansionTest {

  private static final HexFormat HEX = HexFormat.of();

  /**
   * Seed and {@code exportWithPrivate()} of the NodeId derived from it, {@code [32 signingKey][32
   * verifyKey][32 encryptionKey][32 encryptionPubKey]}. Computed independently of this code base
   * (Python {@code cryptography}: Ed25519 and X25519 from raw private bytes, {@code hashlib}
   * SHA-256) and checked against {@code fromSeed} before the expansion moved.
   */
  static Stream<Arguments> pinned() {
    return Stream.of(
        Arguments.of(
            "0000000000000000000000000000000000000000000000000000000000000000",
            "0000000000000000000000000000000000000000000000000000000000000000"
                + "3b6a27bcceb6a42d62a3a8d02a6f0d73653215771de243a63ac048a18b59da29"
                + "66687aadf862bd776c8fc18b8e9f8e20089714856ee233b3902a591d0d5f2925"
                + "c494a9e448d58fe9afe07d53d3ad9eb6a15baac0d837eed4fac62e842e9f7862"),
        Arguments.of(
            "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f",
            "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f"
                + "03a107bff3ce10be1d70dd18e74bc09967e4d6309ba50d5f1ddc8664125531b8"
                + "630dcd2966c4336691125448bbb25b4ff412a49c732db2c8abc1b8581bd710dd"
                + "a5b984e765b978e7151119a21c548350f5d0eb8a26d6b17c74b9d25498bc496b"),
        Arguments.of(
            "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff",
            "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"
                + "76a1592044a6e4f511265bca73a604d90b0529d1df602be30a19a9257660d1f5"
                + "af9613760f72635fbdb44a5a0a63c39f12af30f950a6ee5c971be188e89c4051"
                + "440863ff7c661fc32821454dba910094aa0d08e286e7e94959000829d1ed7061"),
        Arguments.of(
            "77005342818a7274c8a90a78e8d73f1e23d0372d9cf2b04daeeb719629206c91",
            "77005342818a7274c8a90a78e8d73f1e23d0372d9cf2b04daeeb719629206c91"
                + "da86eb9f91451404583bbacf2053a56632cfb91cadae73f96318e66299500cca"
                + "93a53c811c971d3dd3d0fa5e73ee9afc9a9047453bac058b423b4e8a108eb34b"
                + "b51df7e8b6d13d216164fd5a71327306c274d840f5ea3431d1bd1de3385e735c"));
  }

  @ParameterizedTest
  @MethodSource("pinned")
  void fromSeedExportsThePinnedBytes(String seedHex, String exportHex) {
    byte[] seed = HEX.parseHex(seedHex);
    NodeId nodeId = NodeId.fromSeed(seed);

    assertThat(HEX.formatHex(nodeId.exportWithPrivate())).isEqualTo(exportHex);
    assertThat(HEX.formatHex(nodeId.exportPublic()))
        .isEqualTo(exportHex.substring(64, 128) + exportHex.substring(192));
  }

  /** Random seeds: the result equals the former computation, SHA-256 named in identity. */
  @Test
  void fromSeedEqualsTheFormerSha256Expansion() {
    SecureRandom random = new SecureRandom();
    for (int i = 0; i < 32; i++) {
      byte[] seed = new byte[NodeId.KEY_COMPONENT_LEN];
      random.nextBytes(seed);

      KeyPair signing = Protocol23Suites.signature().signer().deriveKeyPair(seed, new byte[0]);
      KeyPair encryption =
          Protocol23Suites.onion()
              .keyAgreement()
              .deriveKeyPair(Sha256Hash.create(seed).getBytes(), new byte[0]);
      byte[] expected =
          concat(
              signing.privateKey().bytes(),
              signing.publicKey().bytes(),
              encryption.privateKey().bytes(),
              encryption.publicKey().bytes());

      assertThat(NodeId.fromSeed(seed).exportWithPrivate()).isEqualTo(expected);
    }
  }

  private static byte[] concat(byte[]... parts) {
    int length = 0;
    for (byte[] part : parts) {
      length += part.length;
    }
    byte[] result = new byte[length];
    int offset = 0;
    for (byte[] part : parts) {
      System.arraycopy(part, 0, result, offset, part.length);
      offset += part.length;
    }
    return result;
  }
}
