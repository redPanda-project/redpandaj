package im.redpanda.crypto.provider.bc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.SignatureContract;
import im.redpanda.crypto.Signer;
import im.redpanda.crypto.Verifier;
import java.math.BigInteger;
import java.security.InvalidKeyException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import org.bouncycastle.crypto.params.Ed25519PrivateKeyParameters;
import org.junit.jupiter.api.Test;

/**
 * {@link BcEd25519} against the {@link SignatureContract} and the known-answer vectors of RFC 8032
 * §7.1.
 */
class BcEd25519Test extends SignatureContract {

  private static final HexFormat HEX = HexFormat.of();
  private static final AlgId ED25519 = AlgId.of(0x0201);

  private final BcEd25519 ed25519 = new BcEd25519();

  @Override
  protected Signer signer() {
    return ed25519;
  }

  @Override
  protected Verifier verifier() {
    return ed25519;
  }

  @Test
  void declaresTheRegistryRowOfEd25519() {
    // SPEC-crypto-agility §2.2: 0x0201, public key 32 bytes, signature 64 bytes.
    assertThat(ed25519.algId()).isEqualTo(ED25519);
    assertThat(ed25519.publicKeyLength()).isEqualTo(32);
    assertThat(ed25519.privateKeyLength()).isEqualTo(32);
    assertThat(ed25519.seedLength()).isEqualTo(32);
    assertThat(ed25519.signatureLength()).isEqualTo(64);
  }

  /** RFC 8032 §7.1, "TEST 1": empty message. */
  @Test
  void rfc8032_section7_1_test1() throws Exception {
    assertVector(
        "9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60",
        "d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a",
        "",
        "e5564300c360ac729086e2cc806e828a84877f1eb8e5d974d873e06522490155"
            + "5fb8821590a33bacc61e39701cf9b46bd25bf5f0595bbe24655141438e7a100b");
  }

  /** RFC 8032 §7.1, "TEST 2": one-byte message. */
  @Test
  void rfc8032_section7_1_test2() throws Exception {
    assertVector(
        "4ccd089b28ff96da9db6c346ec114e0f5b8a319f35aba624da8cf6ed4fb8a6fb",
        "3d4017c3e843895a92b70aa74d1b7ebc9c982ccf2ec4968cc0cd55f12af4660c",
        "72",
        "92a009a9f0d4cab8720e820b5f642540a2b27b5416503f8fb3762223ebdb69da"
            + "085ac1e43e15996e458f3613d0f11d8c387b2eaeb4302aeeb00d291612bb0c00");
  }

  /** RFC 8032 §7.1, "TEST 3": two-byte message. */
  @Test
  void rfc8032_section7_1_test3() throws Exception {
    assertVector(
        "c5aa8df43f9f837bedb7442f31dcb7b166d38535076f094b85ce3a2e0b4458f7",
        "fc51cd8e6218a1a38da47ed00230f0580816ed13ba3303ac5deb911548908025",
        "af82",
        "6291d657deec24024827e69c3abe01a30ce548a284743a445e3680d7db5ac3ac"
            + "18ff9b538d16f290ae67f760984dc6594a7c15e9716ed28dc027beceea1ec40a");
  }

  /** RFC 8032 §7.1, "TEST SHA(abc)": the message is the SHA-512 of "abc" (64 bytes). */
  @Test
  void rfc8032_section7_1_testShaAbc() throws Exception {
    assertVector(
        "833fe62409237b9d62ec77587520911e9a759cec1d19755b7da901b96dca3d42",
        "ec172b93ad5e563bf4932c70e1245034c35467ef2efd4d64ebf819683467e2bf",
        "ddaf35a193617abacc417349ae20413112e6fa4e89a97ea20a9eeee64b55d39a"
            + "2192992a274fc1a836ba3c23a3feebbd454d4423643ce80e2a9ac94fa54ca49f",
        "dc2a4459e7369633a52b1bf277839a00201009a3efbf3ecb69bea2186c26b589"
            + "09351fc9ac90b3ecfdfbc7c66431e0303dca179c138ac17ad9bef1177331a704");
  }

  @Test
  void sign_rejectsAnX25519KeyHandle_verifyReturnsFalseForOne() throws Exception {
    BcX25519 x25519 = new BcX25519();
    KeyPair agreement = x25519.generateKeyPair();
    KeyPair signing = ed25519.generateKeyPair();
    byte[] message = {1, 2, 3};
    byte[] signature = ed25519.sign(signing.privateKey(), message);

    assertThatThrownBy(() -> ed25519.sign(agreement.privateKey(), message))
        .isInstanceOf(InvalidKeyException.class);
    assertThatThrownBy(() -> ed25519.sign(null, message)).isInstanceOf(InvalidKeyException.class);
    assertThat(ed25519.verify(agreement.publicKey(), message, signature)).isFalse();
  }

  /**
   * A 32-byte string that is no point on the curve: {@code publicKey} rejects it with the checked
   * exception, and a handle built around the port still only yields {@code false} from {@code
   * verify} — never an unchecked exception on a packet path.
   */
  @Test
  void aMalformedPublicKeyIsRejectedOnImportAndFalseOnVerify() {
    List<Integer> rejected = new ArrayList<>();
    for (int y = 0; y < 64; y++) {
      byte[] encoding = new byte[32];
      encoding[0] = (byte) y;
      boolean valid;
      try {
        ed25519.publicKey(encoding);
        valid = true;
      } catch (InvalidKeyException e) {
        valid = false;
        rejected.add(y);
      }
      if (!valid) {
        PublicKey forced = new PublicKey(ED25519, encoding);
        assertThat(ed25519.verify(forced, new byte[] {1}, new byte[64])).isFalse();
      }
    }

    // Exactly these: the y without a matching x on the curve (x^2 = (y^2 - 1) / (d y^2 + 1) is
    // not a square; computed here with plain modular arithmetic), plus y = 0 (a point of order
    // 4) and y = 1 (the neutral element), which Bouncy Castle refuses as public keys.
    List<Integer> expected = new ArrayList<>(List.of(0, 1));
    for (int y = 2; y < 64; y++) {
      if (!isOnCurve(y)) {
        expected.add(y);
      }
    }
    assertThat(rejected)
        .isEqualTo(expected)
        .containsExactly(
            0, 1, 2, 7, 8, 11, 12, 13, 17, 20, 22, 31, 34, 36, 38, 41, 45, 46, 47, 49, 50, 53, 59);
  }

  /** Whether {@code -x^2 + y^2 = 1 + d x^2 y^2} has a solution x modulo 2^255 - 19. */
  private static boolean isOnCurve(int y) {
    BigInteger p = BigInteger.ONE.shiftLeft(255).subtract(BigInteger.valueOf(19));
    BigInteger d =
        BigInteger.valueOf(-121665).multiply(BigInteger.valueOf(121666).modInverse(p)).mod(p);
    BigInteger ySquared = BigInteger.valueOf((long) y * y);
    BigInteger numerator = ySquared.subtract(BigInteger.ONE).mod(p);
    BigInteger denominator = d.multiply(ySquared).add(BigInteger.ONE).mod(p);
    BigInteger xSquared = numerator.multiply(denominator.modInverse(p)).mod(p);
    // Euler's criterion
    return xSquared.signum() == 0
        || xSquared.modPow(p.subtract(BigInteger.ONE).shiftRight(1), p).equals(BigInteger.ONE);
  }

  /**
   * Edge-case encodings of RFC 8032 public keys: every small-order point (order 1, 2, 4, 8), the
   * "negative zero" encodings (x = 0 with the sign bit set) and non-canonical y (y >= p) are
   * refused on import with the checked exception; a handle forced around the port verifies nothing,
   * not even the signature (R = neutral element, S = 0) that is algebraically valid for every
   * small-order key under any message.
   */
  @Test
  void smallOrderAndNonCanonicalPublicKeysAreRejectedOnImportAndFalseOnVerify() {
    byte[] signatureOfTheNeutralElement = new byte[64];
    signatureOfTheNeutralElement[0] = 1;
    for (Map.Entry<String, String> edgeCase : Ed25519EdgeCases.PUBLIC_KEYS.entrySet()) {
      byte[] encoding = HEX.parseHex(edgeCase.getValue());

      assertThatThrownBy(() -> ed25519.publicKey(encoding))
          .as(edgeCase.getKey())
          .isInstanceOf(InvalidKeyException.class);
      PublicKey forced = new PublicKey(ED25519, encoding);
      for (byte[] signature : new byte[][] {signatureOfTheNeutralElement, new byte[64]}) {
        assertThat(ed25519.verify(forced, new byte[] {1}, signature))
            .as(edgeCase.getKey())
            .isFalse();
        assertThat(ed25519.verify(forced, new byte[0], signature)).as(edgeCase.getKey()).isFalse();
      }
    }
  }

  /**
   * Signature malleability: S and S + L verify the same equation, RFC 8032 section 5.1.7 demands S
   * < L. The non-canonical twin of a valid signature is refused.
   */
  @Test
  void aSignatureWithNonCanonicalScalarIsRejected() throws Exception {
    KeyPair keys =
        ed25519.keyPairFromPrivate(
            HEX.parseHex("9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60"));
    for (byte[] message : new byte[][] {{}, {1}, HEX.parseHex("af82")}) {
      byte[] signature = ed25519.sign(keys.privateKey(), message);
      byte[] twin = Ed25519EdgeCases.withScalarPlusGroupOrder(signature);

      assertThat(ed25519.verify(keys.publicKey(), message, signature)).isTrue();
      assertThat(twin).isNotEqualTo(signature).hasSize(64);
      assertThat(Arrays.copyOf(twin, 32)).isEqualTo(Arrays.copyOf(signature, 32));
      assertThat(ed25519.verify(keys.publicKey(), message, twin)).isFalse();
    }
    // the fixed vector: message {1} under the key of RFC 8032 TEST 1
    assertThat(
            ed25519.verify(
                keys.publicKey(),
                new byte[] {1},
                HEX.parseHex(
                    "5a2c50c47f0d08230e754a324d9c011385098bc5ff6027948658905a014d9355"
                        + "f373dbad1077a54748820569f11260651caad3fd2e272d939dbd8ee75ae8791f")))
        .isFalse();
    assertThat(
            ed25519.verify(
                keys.publicKey(),
                new byte[] {1},
                HEX.parseHex(
                    "5a2c50c47f0d08230e754a324d9c011385098bc5ff6027948658905a014d9355"
                        + "06a0e550f61393ef71e50dc6121981501caad3fd2e272d939dbd8ee75ae8790f")))
        .isTrue();
  }

  /** Phase 1 defines no labelled derivation: a non-empty label is rejected, never ignored. */
  @Test
  void deriveKeyPair_rejectsANonEmptyLabel() {
    assertThatThrownBy(() -> ed25519.deriveKeyPair(new byte[32], new byte[] {1}))
        .isInstanceOf(IllegalArgumentException.class);
  }

  /**
   * Key generation draws from the random source exactly as {@code new
   * Ed25519PrivateKeyParameters(random)} does (what {@code NodeId.generate} does today): same
   * number and size of draws, same resulting key.
   */
  @Test
  void generateKeyPair_drawsRandomnessExactlyAsBouncyCastleDoes() {
    RecordingRandom reference = new RecordingRandom();
    Ed25519PrivateKeyParameters expected = new Ed25519PrivateKeyParameters(reference);
    RecordingRandom random = new RecordingRandom();

    KeyPair generated = new BcEd25519(random).generateKeyPair();

    assertThat(random.draws()).isEqualTo(reference.draws()).isNotEmpty();
    assertThat(generated.privateKey().bytes()).isEqualTo(expected.getEncoded());
    assertThat(generated.publicKey().bytes()).isEqualTo(expected.generatePublicKey().getEncoded());
  }

  private void assertVector(
      String secretKeyHex, String publicKeyHex, String messageHex, String signatureHex)
      throws InvalidKeyException {
    byte[] message = HEX.parseHex(messageHex);
    byte[] signature = HEX.parseHex(signatureHex);

    KeyPair keys = ed25519.keyPairFromPrivate(HEX.parseHex(secretKeyHex));

    assertThat(keys.publicKey().bytes()).isEqualTo(HEX.parseHex(publicKeyHex));
    assertThat(ed25519.deriveKeyPair(HEX.parseHex(secretKeyHex), NO_LABEL)).isEqualTo(keys);
    assertThat(ed25519.sign(keys.privateKey(), message)).isEqualTo(signature);
    assertThat(ed25519.verify(ed25519.publicKey(HEX.parseHex(publicKeyHex)), message, signature))
        .isTrue();
  }
}
