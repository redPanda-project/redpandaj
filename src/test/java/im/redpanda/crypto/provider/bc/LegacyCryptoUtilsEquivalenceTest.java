package im.redpanda.crypto.provider.bc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import im.redpanda.crypto.AeadAuthenticationException;
import im.redpanda.crypto.KeyPair;
import im.redpanda.identity.crypt.CryptoUtils;
import java.nio.charset.StandardCharsets;
import java.security.InvalidKeyException;
import java.util.HexFormat;
import java.util.Random;
import javax.crypto.AEADBadTagException;
import org.bouncycastle.crypto.params.X25519PrivateKeyParameters;
import org.bouncycastle.crypto.params.X25519PublicKeyParameters;
import org.junit.jupiter.api.Test;

/**
 * MS-CA phase 1 refactoring guard: the adapters produce exactly the bytes {@link CryptoUtils}
 * produces today, for the same inputs.
 *
 * <p><b>Temporary.</b> This test is deleted together with {@code CryptoUtils} in the last step of
 * the phase ({@code ms-ca-p1-07-enforce}); from then on the golden tests and the known-answer
 * vectors carry the guarantee.
 */
class LegacyCryptoUtilsEquivalenceTest {

  private static final HexFormat HEX = HexFormat.of();

  private final BcX25519 x25519 = new BcX25519();
  private final BcAes256Gcm gcm = new BcAes256Gcm();
  private final BcHkdfSha256 hkdf = new BcHkdfSha256();

  /** A fixed seed keeps a failure reproducible; this is test data, not key material. */
  private final Random random = new Random(0x4D53_4341L);

  @Test
  void hkdf_expandOfExtractEqualsHkdfSha256_forEverySpellingOfSaltAndInfo() {
    byte[][] salts = {null, new byte[0], new byte[32], bytes(1), bytes(13), bytes(32), bytes(100)};
    byte[][] infos = {
      null, new byte[0], "redpanda".getBytes(StandardCharsets.UTF_8), bytes(1), bytes(200)
    };
    int[] lengths = {0, 1, 12, 16, 31, 32, 33, 44, 64, 76, 100, 255 * 32};

    for (byte[] ikm : new byte[][] {new byte[0], bytes(1), bytes(32), bytes(64), bytes(500)}) {
      for (byte[] salt : salts) {
        for (byte[] info : infos) {
          for (int length : lengths) {
            assertThat(hkdf.expand(hkdf.extract(salt, ikm), info, length))
                .as(
                    "ikm %d bytes, salt %s, info %s, length %d",
                    ikm.length, describe(salt), describe(info), length)
                .isEqualTo(CryptoUtils.hkdfSha256(ikm, salt, info, length));
          }
        }
      }
    }
  }

  @Test
  void gcm_sealEqualsEncryptGcm_andEachSideOpensTheOther() throws Exception {
    for (int length : new int[] {0, 1, 15, 16, 17, 100, 2048, 70_000}) {
      for (byte[] aad : new byte[][] {null, new byte[0], bytes(1), bytes(20), bytes(300)}) {
        byte[] key = bytes(32);
        byte[] nonce = bytes(12);
        byte[] plaintext = bytes(length);

        byte[] sealed = gcm.seal(key, nonce, plaintext, aad);

        assertThat(sealed)
            .as("plaintext %d bytes, aad %s", length, describe(aad))
            .isEqualTo(CryptoUtils.encryptGcm(key, nonce, plaintext, aad));
        assertThat(CryptoUtils.decryptGcm(key, nonce, sealed, aad)).isEqualTo(plaintext);
        assertThat(gcm.open(key, nonce, CryptoUtils.encryptGcm(key, nonce, plaintext, aad), aad))
            .isEqualTo(plaintext);
      }
    }
  }

  /**
   * Wherever {@code CryptoUtils.decryptGcm} throws {@code AEADBadTagException} — the exception
   * today's callers catch — the port throws its own {@link AeadAuthenticationException}.
   */
  @Test
  void gcm_openFailsWithThePortExceptionExactlyWhereDecryptGcmFailsWithBadTag() throws Exception {
    byte[] key = bytes(32);
    byte[] nonce = bytes(12);
    byte[] aad = bytes(20);
    byte[] sealed = gcm.seal(key, nonce, bytes(100), aad);
    byte[] flipped = sealed.clone();
    flipped[50] ^= 0x01;
    byte[] flippedTag = sealed.clone();
    flippedTag[sealed.length - 1] ^= 0x01;

    byte[][] inputs = {
      flipped, flippedTag, new byte[0], new byte[1], new byte[15], new byte[16], new byte[17]
    };
    for (byte[] input : inputs) {
      assertThatThrownBy(() -> CryptoUtils.decryptGcm(key, nonce, input, aad))
          .as("legacy, input %d bytes", input.length)
          .isInstanceOf(AEADBadTagException.class);
      assertThatThrownBy(() -> gcm.open(key, nonce, input, aad))
          .as("port, input %d bytes", input.length)
          .isInstanceOf(AeadAuthenticationException.class)
          .hasCauseInstanceOf(AEADBadTagException.class);
    }
    assertThatThrownBy(() -> CryptoUtils.decryptGcm(key, nonce, sealed, null))
        .isInstanceOf(AEADBadTagException.class);
    assertThatThrownBy(() -> gcm.open(key, nonce, sealed, null))
        .isInstanceOf(AeadAuthenticationException.class);
  }

  @Test
  void x25519_agreeEqualsCryptoUtilsX25519() throws Exception {
    for (int i = 0; i < 200; i++) {
      byte[] ourPrivate = bytes(32);
      byte[] theirPrivate = bytes(32);
      KeyPair ours = x25519.keyPairFromPrivate(ourPrivate);
      KeyPair theirs = x25519.keyPairFromPrivate(theirPrivate);
      X25519PrivateKeyParameters legacyOurs = new X25519PrivateKeyParameters(ourPrivate, 0);
      X25519PrivateKeyParameters legacyTheirs = new X25519PrivateKeyParameters(theirPrivate, 0);

      assertThat(ours.privateKey().bytes()).isEqualTo(legacyOurs.getEncoded());
      assertThat(ours.publicKey().bytes()).isEqualTo(legacyOurs.generatePublicKey().getEncoded());
      assertThat(x25519.agree(ours.privateKey(), theirs.publicKey()))
          .isEqualTo(CryptoUtils.x25519(legacyOurs, legacyTheirs.generatePublicKey()));
    }
  }

  /** Any 32 bytes as peer key (also with the top bit set): same result or same rejection. */
  @Test
  void x25519_agreeTreatsArbitraryPeerKeysAsCryptoUtilsDoes() throws Exception {
    byte[] ourPrivate = bytes(32);
    KeyPair ours = x25519.keyPairFromPrivate(ourPrivate);
    X25519PrivateKeyParameters legacyOurs = new X25519PrivateKeyParameters(ourPrivate, 0);

    for (int i = 0; i < 200; i++) {
      byte[] peer = bytes(32);
      if (i % 2 == 0) {
        peer[31] |= (byte) 0x80;
      }
      assertThat(x25519.agree(ours.privateKey(), x25519.publicKey(peer)))
          .isEqualTo(CryptoUtils.x25519(legacyOurs, new X25519PublicKeyParameters(peer, 0)));
    }

    String[] degenerate = {
      "0000000000000000000000000000000000000000000000000000000000000000",
      "0100000000000000000000000000000000000000000000000000000000000000",
      "e0eb7a7c3b41b8ae1656e3faf19fc46ada098deb9c32b1fd866205165f49b800",
      "edffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f"
    };
    for (String hex : degenerate) {
      byte[] peer = HEX.parseHex(hex);
      assertThatThrownBy(
              () -> CryptoUtils.x25519(legacyOurs, new X25519PublicKeyParameters(peer, 0)))
          .isInstanceOf(InvalidKeyException.class);
      assertThatThrownBy(() -> x25519.agree(ours.privateKey(), x25519.publicKey(peer)))
          .isInstanceOf(InvalidKeyException.class);
    }
  }

  /** The lengths codecs will read from the ports are today's {@code CryptoUtils} constants. */
  @Test
  void declaredLengthsEqualTheCryptoUtilsConstants() {
    assertThat(gcm.keyLength()).isEqualTo(CryptoUtils.AES_KEY_LEN);
    assertThat(gcm.nonceLength()).isEqualTo(CryptoUtils.GCM_NONCE_LEN);
    assertThat(gcm.tagLength()).isEqualTo(CryptoUtils.GCM_TAG_LEN);
    assertThat(x25519.publicKeyLength()).isEqualTo(CryptoUtils.X25519_KEY_LEN);
    assertThat(x25519.privateKeyLength()).isEqualTo(CryptoUtils.X25519_KEY_LEN);
    assertThat(x25519.sharedSecretLength()).isEqualTo(CryptoUtils.X25519_KEY_LEN);
  }

  private byte[] bytes(int length) {
    byte[] bytes = new byte[length];
    random.nextBytes(bytes);
    return bytes;
  }

  private static String describe(byte[] bytes) {
    return bytes == null ? "null" : bytes.length + " bytes";
  }
}
