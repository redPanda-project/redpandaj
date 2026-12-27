package im.redpanda.crypto.provider.bc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import im.redpanda.crypto.Aead;
import im.redpanda.crypto.AeadAuthenticationException;
import im.redpanda.crypto.AeadContract;
import im.redpanda.crypto.AlgId;
import java.util.HexFormat;
import java.util.Random;
import javax.crypto.AEADBadTagException;
import javax.crypto.Cipher;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import org.junit.jupiter.api.Test;

/**
 * {@link BcAes256Gcm} against the {@link AeadContract} and the 256-bit-key test cases of the GCM
 * specification (McGrew, Viega: "The Galois/Counter Mode of Operation (GCM)", submission to NIST,
 * Appendix B "AES Test Vectors", test cases 13–16). Test cases 17 and 18 use nonces that are not 96
 * bits long, which this adapter rejects by design.
 */
class BcAes256GcmTest extends AeadContract {

  private static final HexFormat HEX = HexFormat.of();

  private static final String ZERO_KEY =
      "0000000000000000000000000000000000000000000000000000000000000000";
  private static final String ZERO_NONCE = "000000000000000000000000";
  private static final String KEY_15 =
      "feffe9928665731c6d6a8f9467308308feffe9928665731c6d6a8f9467308308";
  private static final String NONCE_15 = "cafebabefacedbaddecaf888";

  private final BcAes256Gcm gcm = new BcAes256Gcm();

  @Override
  protected Aead aead() {
    return gcm;
  }

  @Test
  void declaresTheRegistryRowOfAes256Gcm() {
    // SPEC-crypto-agility §2.2: 0x0301, tag 16 bytes.
    assertThat(gcm.algId()).isEqualTo(AlgId.of(0x0301));
    assertThat(gcm.keyLength()).isEqualTo(32);
    assertThat(gcm.nonceLength()).isEqualTo(12);
    assertThat(gcm.tagLength()).isEqualTo(16);
  }

  /** GCM spec test case 13: zero key, zero nonce, empty plaintext, no AAD. */
  @Test
  void gcmSpec_testCase13() throws Exception {
    assertVector(ZERO_KEY, ZERO_NONCE, "", null, "", "530f8afbc74536b9a963b4f1c4cb738b");
  }

  /** GCM spec test case 14: zero key, zero nonce, one zero block, no AAD. */
  @Test
  void gcmSpec_testCase14() throws Exception {
    assertVector(
        ZERO_KEY,
        ZERO_NONCE,
        "00000000000000000000000000000000",
        null,
        "cea7403d4d606b6e074ec5d3baf39d18",
        "d0d1c8a799996bf0265b98b5d48ab919");
  }

  /** GCM spec test case 15: four blocks of plaintext, no AAD. */
  @Test
  void gcmSpec_testCase15() throws Exception {
    assertVector(
        KEY_15,
        NONCE_15,
        "d9313225f88406e5a55909c5aff5269a86a7a9531534f7da2e4c303d8a318a72"
            + "1c3c0c95956809532fcf0e2449a6b525b16aedf5aa0de657ba637b391aafd255",
        null,
        "522dc1f099567d07f47f37a32a84427d643a8cdcbfe5c0c97598a2bd2555d1aa"
            + "8cb08e48590dbb3da7b08b1056828838c5f61e6393ba7a0abcc9f662898015ad",
        "b094dac5d93471bdec1a502270e3cc6c");
  }

  /** GCM spec test case 16: 60 bytes of plaintext with 20 bytes of AAD. */
  @Test
  void gcmSpec_testCase16() throws Exception {
    assertVector(
        KEY_15,
        NONCE_15,
        "d9313225f88406e5a55909c5aff5269a86a7a9531534f7da2e4c303d8a318a72"
            + "1c3c0c95956809532fcf0e2449a6b525b16aedf5aa0de657ba637b39",
        "feedfacedeadbeeffeedfacedeadbeefabaddad2",
        "522dc1f099567d07f47f37a32a84427d643a8cdcbfe5c0c97598a2bd2555d1aa"
            + "8cb08e48590dbb3da7b08b1056828838c5f61e6393ba7a0abcc9f662",
        "76fc6ece0f4e1768cddf8853bb2d551b");
  }

  private void assertVector(
      String keyHex,
      String nonceHex,
      String plaintextHex,
      String aadHex,
      String ciphertextHex,
      String tagHex)
      throws Exception {
    byte[] key = HEX.parseHex(keyHex);
    byte[] nonce = HEX.parseHex(nonceHex);
    byte[] plaintext = HEX.parseHex(plaintextHex);
    byte[] aad = aadHex == null ? null : HEX.parseHex(aadHex);
    byte[] ciphertextAndTag = HEX.parseHex(ciphertextHex + tagHex);

    assertThat(gcm.seal(key, nonce, plaintext, aad)).isEqualTo(ciphertextAndTag);
    assertThat(gcm.open(key, nonce, ciphertextAndTag, aad)).isEqualTo(plaintext);
  }

  /**
   * Independent expectation: the adapter is the plain JCA call {@code
   * Cipher.getInstance("AES/GCM/NoPadding")} with a 128-bit tag — the call protocol 23 made before
   * the ports existed — for plaintexts from empty to larger than a frame and every spelling of "no
   * associated data"; each side opens what the other sealed.
   */
  @Test
  void sealAndOpen_equalThePlainJcaCipher() throws Exception {
    Random random = new Random(0x4D53_4341L); // fixed seed: test data, not key material
    for (int length : new int[] {0, 1, 15, 16, 17, 100, 2048, 70_000}) {
      for (byte[] aad :
          new byte[][] {
            null, new byte[0], bytes(random, 1), bytes(random, 20), bytes(random, 300)
          }) {
        byte[] key = bytes(random, 32);
        byte[] nonce = bytes(random, 12);
        byte[] plaintext = bytes(random, length);

        byte[] sealed = gcm.seal(key, nonce, plaintext, aad);

        assertThat(sealed)
            .as("plaintext %d bytes, aad %s", length, aad == null ? "null" : aad.length + " bytes")
            .isEqualTo(jca(Cipher.ENCRYPT_MODE, key, nonce, plaintext, aad));
        assertThat(jca(Cipher.DECRYPT_MODE, key, nonce, sealed, aad)).isEqualTo(plaintext);
        assertThat(gcm.open(key, nonce, jca(Cipher.ENCRYPT_MODE, key, nonce, plaintext, aad), aad))
            .isEqualTo(plaintext);
      }
    }
  }

  /**
   * Wherever the plain JCA cipher throws {@link AEADBadTagException}, the port throws its own
   * {@link AeadAuthenticationException} and keeps the library's exception as the cause — also for
   * inputs shorter than a tag, which the library reports the same way.
   */
  @Test
  void open_failsWithThePortExceptionExactlyWhereTheJcaCipherFailsWithBadTag() throws Exception {
    Random random = new Random(0x4D53_4341L);
    byte[] key = bytes(random, 32);
    byte[] nonce = bytes(random, 12);
    byte[] aad = bytes(random, 20);
    byte[] sealed = gcm.seal(key, nonce, bytes(random, 100), aad);
    byte[] flipped = sealed.clone();
    flipped[50] ^= 0x01;
    byte[] flippedTag = sealed.clone();
    flippedTag[sealed.length - 1] ^= 0x01;

    byte[][] inputs = {
      flipped, flippedTag, new byte[0], new byte[1], new byte[15], new byte[16], new byte[17]
    };
    for (byte[] input : inputs) {
      assertThatThrownBy(() -> jca(Cipher.DECRYPT_MODE, key, nonce, input, aad))
          .as("JCA, input %d bytes", input.length)
          .isInstanceOf(AEADBadTagException.class);
      assertThatThrownBy(() -> gcm.open(key, nonce, input, aad))
          .as("port, input %d bytes", input.length)
          .isInstanceOf(AeadAuthenticationException.class)
          .hasCauseInstanceOf(AEADBadTagException.class);
    }
    assertThatThrownBy(() -> jca(Cipher.DECRYPT_MODE, key, nonce, sealed, null))
        .isInstanceOf(AEADBadTagException.class);
    assertThatThrownBy(() -> gcm.open(key, nonce, sealed, null))
        .isInstanceOf(AeadAuthenticationException.class);
  }

  private static byte[] jca(int mode, byte[] key, byte[] nonce, byte[] input, byte[] aad)
      throws Exception {
    Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
    cipher.init(mode, new SecretKeySpec(key, "AES"), new GCMParameterSpec(128, nonce));
    if (aad != null) {
      cipher.updateAAD(aad);
    }
    return cipher.doFinal(input);
  }

  private static byte[] bytes(Random random, int length) {
    byte[] bytes = new byte[length];
    random.nextBytes(bytes);
    return bytes;
  }
}
