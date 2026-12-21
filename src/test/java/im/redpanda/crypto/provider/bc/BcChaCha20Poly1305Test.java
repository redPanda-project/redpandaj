package im.redpanda.crypto.provider.bc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import im.redpanda.crypto.Aead;
import im.redpanda.crypto.AeadAuthenticationException;
import im.redpanda.crypto.AeadContract;
import im.redpanda.crypto.AlgId;
import java.nio.charset.StandardCharsets;
import java.security.InvalidAlgorithmParameterException;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Random;
import javax.crypto.AEADBadTagException;
import org.bouncycastle.crypto.modes.ChaCha20Poly1305;
import org.bouncycastle.crypto.params.AEADParameters;
import org.bouncycastle.crypto.params.KeyParameter;
import org.junit.jupiter.api.Test;

/**
 * {@link BcChaCha20Poly1305} against the {@link AeadContract}, the AEAD test vector of RFC 8439
 * §2.8.2, the Wycheproof vectors {@code chacha20_poly1305_test.json} and, as an independent
 * implementation, the lightweight {@code ChaCha20Poly1305} of Bouncy Castle (the adapter resolves
 * to the JDK's cipher).
 */
class BcChaCha20Poly1305Test extends AeadContract {

  private static final HexFormat HEX = HexFormat.of();

  private final BcChaCha20Poly1305 chacha = new BcChaCha20Poly1305();

  @Override
  protected Aead aead() {
    return chacha;
  }

  @Test
  void declaresTheRegistryRowOfChaCha20Poly1305() {
    // SPEC-crypto-agility §2.2: 0x0302, tag 16 bytes; RFC 8439 §2.8: 256-bit key, 96-bit nonce.
    assertThat(chacha.algId()).isEqualTo(AlgId.of(0x0302));
    assertThat(chacha.keyLength()).isEqualTo(32);
    assertThat(chacha.nonceLength()).isEqualTo(12);
    assertThat(chacha.tagLength()).isEqualTo(16);
  }

  /** RFC 8439 §2.8.2: example and test vector for AEAD_CHACHA20_POLY1305. */
  @Test
  void rfc8439_section2_8_2() throws Exception {
    byte[] key = HEX.parseHex("808182838485868788898a8b8c8d8e8f909192939495969798999a9b9c9d9e9f");
    byte[] nonce = HEX.parseHex("070000004041424344454647");
    byte[] aad = HEX.parseHex("50515253c0c1c2c3c4c5c6c7");
    byte[] plaintext =
        ("Ladies and Gentlemen of the class of '99: If I could offer you only one tip for the"
                + " future, sunscreen would be it.")
            .getBytes(StandardCharsets.US_ASCII);
    byte[] ciphertextAndTag =
        HEX.parseHex(
            "d31a8d34648e60db7b86afbc53ef7ec2a4aded51296e08fea9e2b5a736ee62d6"
                + "3dbea45e8ca9671282fafb69da92728b1a71de0a9e060b2905d6a5b67ecd3b36"
                + "92ddbd7f2d778b8c9803aee328091b58fab324e4fad675945585808b4831d7bc"
                + "3ff4def08e4b7a9de576d26586cec64b6116"
                + "1ae10b594f09e26a7e902ecbd0600691");

    assertThat(chacha.seal(key, nonce, plaintext, aad)).isEqualTo(ciphertextAndTag);
    assertThat(chacha.open(key, nonce, ciphertextAndTag, aad)).isEqualTo(plaintext);
  }

  /**
   * Every Wycheproof case: with a 96-bit nonce a valid case seals to {@code ct || tag} and opens
   * back, an invalid one fails to open with the port's authentication exception; a case with any
   * other nonce length is rejected by the nonce check, on both sides.
   */
  @Test
  void wycheproof_chacha20Poly1305() throws Exception {
    List<WycheproofVectors.TestCase> cases = WycheproofVectors.load("chacha20_poly1305_test.json");
    int valid = 0;
    int invalid = 0;
    int otherNonce = 0;

    for (WycheproofVectors.TestCase tc : cases) {
      byte[] key = HEX.parseHex(tc.string("key"));
      byte[] nonce = HEX.parseHex(tc.string("iv"));
      byte[] aad = HEX.parseHex(tc.string("aad"));
      byte[] msg = HEX.parseHex(tc.string("msg"));
      byte[] ciphertextAndTag = HEX.parseHex(tc.string("ct") + tc.string("tag"));

      if (nonce.length != 12) {
        assertThat(tc.result()).as("%s", tc).isEqualTo("invalid");
        assertThatThrownBy(() -> chacha.open(key, nonce, ciphertextAndTag, aad))
            .as("%s", tc)
            .isInstanceOf(InvalidAlgorithmParameterException.class);
        assertThatThrownBy(() -> chacha.seal(key, nonce, msg, aad))
            .as("%s", tc)
            .isInstanceOf(InvalidAlgorithmParameterException.class);
        otherNonce++;
      } else if (tc.result().equals("valid")) {
        assertThat(chacha.seal(key, nonce, msg, aad)).as("%s", tc).isEqualTo(ciphertextAndTag);
        assertThat(chacha.open(key, nonce, ciphertextAndTag, aad)).as("%s", tc).isEqualTo(msg);
        valid++;
      } else {
        assertThat(tc.result()).as("%s", tc).isEqualTo("invalid");
        assertThatThrownBy(() -> chacha.open(key, nonce, ciphertextAndTag, aad))
            .as("%s", tc)
            .isInstanceOf(AeadAuthenticationException.class)
            .hasCauseInstanceOf(AEADBadTagException.class);
        invalid++;
      }
    }

    // Counts of the committed file (C2SP/wycheproof testvectors_v1, see the README there).
    assertThat(new int[] {valid, invalid, otherNonce}).containsExactly(256, 60, 9);
  }

  /**
   * Independent expectation: the adapter (the JDK's cipher) and the lightweight {@code
   * ChaCha20Poly1305} of Bouncy Castle agree for plaintexts from empty to larger than a frame and
   * every spelling of "no associated data"; each side opens what the other sealed.
   */
  @Test
  void sealAndOpen_equalTheLightweightBouncyCastleCipher() throws Exception {
    Random random = new Random(0x4D53_4341L); // fixed seed: test data, not key material
    for (int length : new int[] {0, 1, 15, 16, 17, 63, 64, 65, 100, 2048, 70_000}) {
      for (byte[] aad :
          new byte[][] {
            null, new byte[0], bytes(random, 1), bytes(random, 20), bytes(random, 300)
          }) {
        byte[] key = bytes(random, 32);
        byte[] nonce = bytes(random, 12);
        byte[] plaintext = bytes(random, length);

        byte[] sealed = chacha.seal(key, nonce, plaintext, aad);

        assertThat(sealed)
            .as("plaintext %d bytes, aad %s", length, aad == null ? "null" : aad.length + " bytes")
            .isEqualTo(lightweight(true, key, nonce, plaintext, aad));
        assertThat(lightweight(false, key, nonce, sealed, aad)).isEqualTo(plaintext);
        assertThat(chacha.open(key, nonce, lightweight(true, key, nonce, plaintext, aad), aad))
            .isEqualTo(plaintext);
      }
    }
  }

  /** Inputs shorter than a tag and a flipped bit anywhere fail with the port exception. */
  @Test
  void open_failsWithThePortExceptionForShortOrTamperedInput() throws Exception {
    Random random = new Random(0x4D53_4341L);
    byte[] key = bytes(random, 32);
    byte[] nonce = bytes(random, 12);
    byte[] aad = bytes(random, 20);
    byte[] sealed = chacha.seal(key, nonce, bytes(random, 100), aad);

    for (int i = 0; i < sealed.length; i++) {
      byte[] flipped = sealed.clone();
      flipped[i] ^= 0x01;
      assertThatThrownBy(() -> chacha.open(key, nonce, flipped, aad))
          .as("bit flipped in byte %d", i)
          .isInstanceOf(AeadAuthenticationException.class);
    }
    for (int length : new int[] {0, 1, 15, 16, 17}) {
      assertThatThrownBy(() -> chacha.open(key, nonce, new byte[length], aad))
          .as("input %d bytes", length)
          .isInstanceOf(AeadAuthenticationException.class);
    }
  }

  private static byte[] lightweight(
      boolean encrypt, byte[] key, byte[] nonce, byte[] input, byte[] aad) throws Exception {
    ChaCha20Poly1305 cipher = new ChaCha20Poly1305();
    cipher.init(encrypt, new AEADParameters(new KeyParameter(key), 128, nonce, aad));
    byte[] out = new byte[cipher.getOutputSize(input.length)];
    int written = cipher.processBytes(input, 0, input.length, out, 0);
    written += cipher.doFinal(out, written);
    return written == out.length ? out : Arrays.copyOf(out, written);
  }

  private static byte[] bytes(Random random, int length) {
    byte[] bytes = new byte[length];
    random.nextBytes(bytes);
    return bytes;
  }
}
