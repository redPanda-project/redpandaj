package im.redpanda.identity;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import im.redpanda.golden.GoldenRandom;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Random;
import org.bouncycastle.crypto.params.X25519PrivateKeyParameters;
import org.junit.jupiter.api.Test;

/**
 * The accept/reject behaviour and the exception types at {@link NodeId}'s public API, as they were
 * before MS-CA phase 1 moved the class onto the crypto ports (T189 step 03).
 *
 * <p>Every expectation in this class was established by running it against the parent commit
 * ({@code ms-ca-p1-02-suites}, where {@code NodeId} still held BouncyCastle key objects); it uses
 * only API that exists on both sides. Callers depend on the exact types: {@code KadContent}, {@code
 * PeerExchangeHandler}, {@code ConnectionHandler} and {@code NodeIdTypeAdapter} catch {@code
 * IllegalArgumentException} around {@code importPublic}, {@code NodeIdCodec} around {@code
 * importWithPrivate}.
 */
class NodeIdApiContractTest {

  private static final byte[] SEED = filled(32, 7);

  /**
   * Verify-key encodings and whether they are accepted. The rejected ones are not points on the
   * curve or not canonical; the port reports those with a checked {@code InvalidKeyException},
   * which {@code importPublic} has to turn back into the unchecked exception of before.
   */
  private static final String[][] VERIFY_KEYS = {
    {"0000000000000000000000000000000000000000000000000000000000000000", "reject"},
    {"0100000000000000000000000000000000000000000000000000000000000000", "reject"},
    {"0200000000000000000000000000000000000000000000000000000000000000", "reject"},
    {"0300000000000000000000000000000000000000000000000000000000000000", "accept"},
    {"0400000000000000000000000000000000000000000000000000000000000000", "accept"},
    {"0500000000000000000000000000000000000000000000000000000000000000", "accept"},
    {"0600000000000000000000000000000000000000000000000000000000000000", "accept"},
    {"0700000000000000000000000000000000000000000000000000000000000000", "reject"},
    {"ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff", "reject"},
    {"ecffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f", "reject"},
    {"edffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f", "reject"},
    {"0000000000000000000000000000000000000000000000000000000000000080", "reject"},
  };

  @Test
  void importPublic_rejectsAWrongLengthWithIllegalArgumentException() {
    for (byte[] bytes : new byte[][] {null, new byte[0], new byte[63], new byte[65]}) {
      assertThatThrownBy(() -> NodeId.importPublic(bytes))
          .isExactlyInstanceOf(IllegalArgumentException.class)
          .hasMessage("public NodeId export must be exactly 64 bytes");
    }
  }

  @Test
  void importPublic_acceptsAndRejectsVerifyKeysAsBefore() {
    byte[] encryptionKey = filled(32, 9);
    int rejected = 0;
    for (String[] row : VERIFY_KEYS) {
      byte[] export =
          ByteBuffer.allocate(64).put(HexFormat.of().parseHex(row[0])).put(encryptionKey).array();
      if (row[1].equals("accept")) {
        NodeId imported = NodeId.importPublic(export);
        assertThat(imported.exportPublic()).as(row[0]).isEqualTo(export);
        assertThat(imported.hasKey()).isTrue();
        assertThat(imported.hasPrivate()).isFalse();
      } else {
        rejected++;
        assertThatThrownBy(() -> NodeId.importPublic(export))
            .as(row[0])
            .isExactlyInstanceOf(IllegalArgumentException.class)
            .hasMessage("invalid public key");
      }
    }
    assertThat(rejected).isPositive().isLessThan(VERIFY_KEYS.length);
  }

  /** Any 32 bytes are an X25519 public key encoding: the second half is never looked at. */
  @Test
  void importPublic_acceptsEveryEncryptionKeyHalf() {
    byte[] verifyKey = NodeId.fromSeed(SEED).getVerifyKeyBytes();
    Random random = new Random(3);
    byte[][] halves = {new byte[32], filled(32, 0xFF), filled(32, 1), new byte[32], new byte[32]};
    random.nextBytes(halves[3]);
    halves[4][0] = 1; // u = 1, a small-order point: rejected at agreement time, not at import
    for (byte[] half : halves) {
      byte[] export = ByteBuffer.allocate(64).put(verifyKey).put(half).array();
      assertThat(NodeId.importPublic(export).exportPublic()).isEqualTo(export);
    }
  }

  @Test
  void importWithPrivate_rejectsAWrongLengthWithIllegalArgumentException() {
    for (byte[] bytes : new byte[][] {null, new byte[0], new byte[64], new byte[127]}) {
      assertThatThrownBy(() -> NodeId.importWithPrivate(bytes))
          .isExactlyInstanceOf(IllegalArgumentException.class)
          .hasMessage("private NodeId export must be exactly 128 bytes");
    }
  }

  @Test
  void importWithPrivate_rejectsPublicHalvesThatDoNotMatch() {
    byte[] export = NodeId.fromSeed(SEED).exportWithPrivate();
    for (int position : new int[] {32, 63, 96, 127}) {
      byte[] broken = export.clone();
      broken[position] ^= 1;
      assertThatThrownBy(() -> NodeId.importWithPrivate(broken))
          .as("byte %d", position)
          .isExactlyInstanceOf(IllegalArgumentException.class)
          .hasMessage("public keys in private export do not match private keys");
    }
  }

  /** Any 32 bytes are a private key of either algorithm, including all zeroes and all ones. */
  @Test
  void importWithPrivate_acceptsEveryPrivateKeyValue() {
    for (int fill : new int[] {0x00, 0xFF, 0x80}) {
      byte[] signing = filled(32, fill);
      byte[] encryption = filled(32, fill ^ 0x55);
      byte[] donorExport = privateExportOf(signing, encryption);

      NodeId imported = NodeId.importWithPrivate(donorExport);

      assertThat(imported.exportWithPrivate()).isEqualTo(donorExport);
      assertThat(Arrays.copyOfRange(donorExport, 0, 32)).isEqualTo(signing);
      assertThat(Arrays.copyOfRange(donorExport, 64, 96)).isEqualTo(encryption);
    }
  }

  @Test
  void fromSeed_rejectsAWrongLengthWithIllegalArgumentException() {
    for (byte[] seed : new byte[][] {null, new byte[0], new byte[31], new byte[33]}) {
      assertThatThrownBy(() -> NodeId.fromSeed(seed))
          .isExactlyInstanceOf(IllegalArgumentException.class)
          .hasMessage("seed must be exactly 32 bytes");
    }
  }

  @Test
  void sign_withoutPrivateKeyThrowsAPlainRuntimeException() {
    NodeId publicOnly = NodeId.importPublic(NodeId.fromSeed(SEED).exportPublic());
    NodeId idOnly = new NodeId(publicOnly.getKademliaId());

    for (NodeId nodeId : new NodeId[] {publicOnly, idOnly}) {
      assertThatThrownBy(() -> nodeId.sign(new byte[1]))
          .isExactlyInstanceOf(RuntimeException.class)
          .hasMessage("this NodeId can not be used for signing since there is no private key!");
    }
  }

  @Test
  void sign_ofNullThrowsNullPointerException() {
    NodeId nodeId = NodeId.fromSeed(SEED);

    assertThatThrownBy(() -> nodeId.sign(null)).isExactlyInstanceOf(NullPointerException.class);
  }

  @Test
  void verify_answersFalseInsteadOfThrowing() {
    NodeId nodeId = NodeId.fromSeed(SEED);
    byte[] message = {1, 2, 3};
    byte[] signature = nodeId.sign(message);
    NodeId idOnly = new NodeId(nodeId.getKademliaId());

    assertThat(nodeId.verify(message, signature)).isTrue();
    assertThat(nodeId.verify(new byte[0], nodeId.sign(new byte[0]))).isTrue();
    assertThat(nodeId.verify(null, signature)).isFalse();
    assertThat(nodeId.verify(message, null)).isFalse();
    assertThat(nodeId.verify(message, new byte[0])).isFalse();
    assertThat(nodeId.verify(message, Arrays.copyOf(signature, 63))).isFalse();
    assertThat(nodeId.verify(message, Arrays.copyOf(signature, 65))).isFalse();
    assertThat(nodeId.verify(message, new byte[64])).isFalse();
    assertThat(nodeId.verify(message, filled(64, 0xFF))).isFalse();
    assertThat(idOnly.verify(message, signature)).isFalse();
    assertThat(idOnly.verify(null, null)).isFalse();
  }

  @Test
  void exports_ofANodeIdWithoutTheNeededKeysThrowAsBefore() {
    NodeId full = NodeId.fromSeed(SEED);
    NodeId publicOnly = NodeId.importPublic(full.exportPublic());
    NodeId idOnly = new NodeId(full.getKademliaId());

    assertThatThrownBy(publicOnly::exportWithPrivate)
        .isExactlyInstanceOf(IllegalStateException.class)
        .hasMessage("this NodeId has no private keys to export!");
    assertThatThrownBy(idOnly::exportWithPrivate).isExactlyInstanceOf(IllegalStateException.class);
    assertThatThrownBy(idOnly::exportPublic).isExactlyInstanceOf(NullPointerException.class);
    assertThatThrownBy(idOnly::getVerifyKeyBytes).isExactlyInstanceOf(NullPointerException.class);
    assertThatThrownBy(idOnly::checkValid).isExactlyInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> new NodeId((KademliaId) null).getKademliaId())
        .isExactlyInstanceOf(NullPointerException.class);
    assertThat(idOnly.hasKey()).isFalse();
    assertThat(idOnly.hasPrivate()).isFalse();
    assertThat(idOnly.getKademliaId()).isEqualTo(full.getKademliaId());
  }

  /**
   * Generation draws 32 bytes for the signing key, then 32 bytes for the encryption key, and
   * nothing else; the encryption key is stored clamped as RFC 7748 defines it.
   */
  @Test
  void generateWithSimpleKey_drawsTheSigningKeyFirstThenTheEncryptionKey() {
    String seed = "NodeIdApiContractTest.generate";
    byte[] export;
    long drawn;
    try (GoldenRandom.Session session = GoldenRandom.activate(seed)) {
      export = NodeId.generateWithSimpleKey().exportWithPrivate();
      drawn = session.bytesDrawn();
    }
    byte[] second = GoldenRandom.streamBytes(seed, 32, 32);
    second[0] &= (byte) 0xF8;
    second[31] &= 0x7F;
    second[31] |= 0x40;

    assertThat(drawn).isEqualTo(64);
    assertThat(Arrays.copyOfRange(export, 0, 32)).isEqualTo(GoldenRandom.streamBytes(seed, 0, 32));
    assertThat(Arrays.copyOfRange(export, 64, 96)).isEqualTo(second);
  }

  /** {@code new KademliaId()} draws its 20 bytes inside the constructor call. */
  @Test
  void randomKademliaId_drawsItsTwentyBytesInTheConstructorCall() {
    String seed = "NodeIdApiContractTest.kademliaId";
    try (GoldenRandom.Session session = GoldenRandom.activate(seed)) {
      assertThat(session.bytesDrawn()).isZero();
      KademliaId first = new KademliaId();
      assertThat(session.bytesDrawn()).isEqualTo(20);
      KademliaId second = new KademliaId();
      assertThat(session.bytesDrawn()).isEqualTo(40);

      assertThat(first.getBytes()).isEqualTo(GoldenRandom.streamBytes(seed, 0, 20));
      assertThat(second.getBytes()).isEqualTo(GoldenRandom.streamBytes(seed, 20, 20));
    }
  }

  /** A private export for arbitrary private key bytes, with the public halves the node derives. */
  private static byte[] privateExportOf(byte[] signing, byte[] encryption) {
    byte[] verify = NodeId.fromSeed(signing).getVerifyKeyBytes();
    byte[] encryptionPublic =
        new X25519PrivateKeyParameters(encryption, 0).generatePublicKey().getEncoded();
    return ByteBuffer.allocate(128)
        .put(signing)
        .put(verify)
        .put(encryption)
        .put(encryptionPublic)
        .array();
  }

  private static byte[] filled(int length, int value) {
    byte[] bytes = new byte[length];
    Arrays.fill(bytes, (byte) value);
    return bytes;
  }
}
