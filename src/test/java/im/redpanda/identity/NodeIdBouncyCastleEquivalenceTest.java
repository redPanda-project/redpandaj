package im.redpanda.identity;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.ByteBuffer;
import java.util.Random;
import org.bouncycastle.crypto.params.Ed25519PrivateKeyParameters;
import org.bouncycastle.crypto.params.Ed25519PublicKeyParameters;
import org.bouncycastle.crypto.signers.Ed25519Signer;
import org.junit.jupiter.api.Test;

/**
 * Randomized comparison of {@link NodeId} with raw BouncyCastle, i.e. with the code {@code NodeId}
 * contained before MS-CA phase 1 moved it onto the crypto ports (T189 step 03): which verify keys
 * {@code importPublic} accepts and with which exception it refuses the others, what {@code verify}
 * answers for intact and broken signatures, and the bytes {@code sign} produces.
 *
 * <p>The reference side below is the old body of the three methods, written out with BouncyCastle
 * types. It replaces the {@code NodeIdPortEquivalenceTest} of step 01, which compared {@code
 * NodeId} with the ports and lost its meaning when {@code NodeId} started to call them.
 */
class NodeIdBouncyCastleEquivalenceTest {

  /** A fixed seed keeps a failure reproducible; this is test data, not key material. */
  private final Random random = new Random(0x4E4F_4445L);

  /**
   * 64 small/degenerate encodings (one low byte, the rest zero) and 336 random ones: the same are
   * accepted, and the refusal has the same type and message.
   */
  @Test
  void importPublic_acceptsAndRefusesTheVerifyKeysBouncyCastleDoes() {
    int accepted = 0;
    int rejected = 0;
    for (int i = 0; i < 400; i++) {
      byte[] verifyKey = i < 64 ? new byte[32] : bytes(32);
      if (i < 64) {
        verifyKey[0] = (byte) i;
      }
      byte[] export = ByteBuffer.allocate(64).put(verifyKey).put(bytes(32)).array();

      RuntimeException bouncyCastleRefusal = null;
      try {
        new Ed25519PublicKeyParameters(export, 0);
      } catch (RuntimeException e) {
        bouncyCastleRefusal = e;
      }

      if (bouncyCastleRefusal == null) {
        assertThat(NodeId.importPublic(export).exportPublic())
            .as("verify key #%d", i)
            .isEqualTo(export);
        accepted++;
      } else {
        assertThatThrownBy(() -> NodeId.importPublic(export))
            .as("verify key #%d", i)
            .isExactlyInstanceOf(bouncyCastleRefusal.getClass())
            .hasMessage(bouncyCastleRefusal.getMessage());
        rejected++;
      }
    }

    assertThat(accepted).as("both outcomes occur").isGreaterThan(50);
    assertThat(rejected).as("both outcomes occur").isGreaterThan(50);
  }

  /** The wrong lengths the old length guard refused, and {@code null}. */
  @Test
  void importPublic_refusesWrongLengthsWithIllegalArgumentException() {
    for (byte[] export : new byte[][] {null, new byte[0], bytes(32), bytes(63), bytes(65)}) {
      assertThatThrownBy(() -> NodeId.importPublic(export))
          .isExactlyInstanceOf(IllegalArgumentException.class);
    }
  }

  @Test
  void sign_producesTheBytesBouncyCastleProduces() {
    for (int length : new int[] {0, 1, 31, 32, 33, 100, 5000}) {
      for (int trial = 0; trial < 10; trial++) {
        byte[] seed = bytes(32);
        byte[] message = bytes(length);

        assertThat(NodeId.fromSeed(seed).sign(message))
            .as("message of %d bytes", length)
            .isEqualTo(bouncyCastleSign(seed, message));
      }
    }
  }

  /** A {@code null} message was a {@code NullPointerException} in {@code sign} and still is. */
  @Test
  void sign_ofANullMessageFailsLikeBouncyCastle() {
    byte[] seed = bytes(32);

    assertThatThrownBy(() -> bouncyCastleSign(seed, null))
        .isExactlyInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> NodeId.fromSeed(seed).sign(null))
        .isExactlyInstanceOf(NullPointerException.class);
  }

  /**
   * 100 random single-bit flips per message length, wrong lengths, a foreign key and a {@code null}
   * message: {@code verify} answers what the old BouncyCastle code answered, for the NodeId that
   * holds the private keys and for the one imported from the public export.
   */
  @Test
  void verify_answersWhatBouncyCastleAnswers() {
    int falseAnswers = 0;
    for (int length : new int[] {0, 1, 32, 100, 5000}) {
      byte[] seed = bytes(32);
      byte[] message = bytes(length);
      NodeId withPrivate = NodeId.fromSeed(seed);
      NodeId publicOnly = NodeId.importPublic(withPrivate.exportPublic());
      byte[] verifyKey = withPrivate.getVerifyKeyBytes();
      byte[] signature = bouncyCastleSign(seed, message);

      assertThat(bouncyCastleVerify(verifyKey, message, signature)).isTrue();
      assertThat(withPrivate.verify(message, signature)).isTrue();
      assertThat(publicOnly.verify(message, signature)).isTrue();

      for (int trial = 0; trial < 100; trial++) {
        byte[] broken = signature.clone();
        broken[random.nextInt(broken.length)] ^= (byte) (1 << random.nextInt(8));
        boolean expected = bouncyCastleVerify(verifyKey, message, broken);

        assertThat(withPrivate.verify(message, broken)).isEqualTo(expected);
        assertThat(publicOnly.verify(message, broken)).isEqualTo(expected);
        falseAnswers += expected ? 0 : 1;
      }
      for (int trial = 0; trial < 20; trial++) {
        byte[] randomSignature = bytes(64);
        assertThat(publicOnly.verify(message, randomSignature))
            .isEqualTo(bouncyCastleVerify(verifyKey, message, randomSignature));
      }
      for (byte[] wrongLength :
          new byte[][] {null, new byte[0], bytes(63), bytes(65), new byte[128]}) {
        assertThat(publicOnly.verify(message, wrongLength))
            .isEqualTo(bouncyCastleVerify(verifyKey, message, wrongLength))
            .isFalse();
      }

      byte[] strangerKey = NodeId.fromSeed(bytes(32)).getVerifyKeyBytes();
      assertThat(NodeId.fromSeed(bytes(32)).verify(message, signature)).isFalse();
      assertThat(bouncyCastleVerify(strangerKey, message, signature)).isFalse();

      assertThat(bouncyCastleVerify(verifyKey, null, signature)).isFalse();
      assertThat(withPrivate.verify(null, signature)).isFalse();
      assertThat(publicOnly.verify(null, signature)).isFalse();
    }
    assertThat(falseAnswers).as("every flipped bit breaks the signature").isEqualTo(500);
  }

  /** The body of {@code NodeId.sign} before step 03. */
  private static byte[] bouncyCastleSign(byte[] seed, byte[] message) {
    Ed25519Signer signer = new Ed25519Signer();
    signer.init(true, new Ed25519PrivateKeyParameters(seed, 0));
    signer.update(message, 0, message.length);
    return signer.generateSignature();
  }

  /** The body of {@code NodeId.verify} before step 03, with its catch of every runtime failure. */
  private static boolean bouncyCastleVerify(byte[] verifyKey, byte[] message, byte[] signature) {
    if (signature == null || signature.length != NodeId.SIGNATURE_LEN) {
      return false;
    }
    try {
      Ed25519Signer signer = new Ed25519Signer();
      signer.init(false, new Ed25519PublicKeyParameters(verifyKey, 0));
      signer.update(message, 0, message.length);
      return signer.verifySignature(signature);
    } catch (RuntimeException e) {
      return false;
    }
  }

  private byte[] bytes(int length) {
    byte[] bytes = new byte[length];
    random.nextBytes(bytes);
    return bytes;
  }
}
