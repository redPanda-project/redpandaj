package im.redpanda.crypto.provider.bc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.AlgorithmProvider;
import im.redpanda.crypto.DiffieHellman;
import im.redpanda.crypto.Kdf;
import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.Signer;
import im.redpanda.crypto.Verifier;
import im.redpanda.identity.NodeId;
import java.nio.ByteBuffer;
import java.security.InvalidKeyException;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Map;
import java.util.Random;
import java.util.ServiceLoader;
import org.junit.jupiter.api.Test;

/**
 * MS-CA phase 1 refactoring guard: everything {@link NodeId} does with keys today can be expressed
 * through the ports, byte for byte. The ports are obtained the way production code will obtain
 * them, through {@link ServiceLoader}; {@code NodeId} is used through its byte-level API only.
 *
 * <p>Step {@code ms-ca-p1-03-identity} moves {@code NodeId} onto the ports; from then on this test
 * compares the ports with themselves and may be deleted (at the latest with {@code CryptoUtils} in
 * {@code ms-ca-p1-07-enforce}).
 */
class NodeIdPortEquivalenceTest {

  private static final byte[] NO_LABEL = new byte[0];

  private final AlgorithmProvider provider =
      ServiceLoader.load(AlgorithmProvider.class).findFirst().orElseThrow();
  private final DiffieHellman x25519 = provider.diffieHellman(AlgId.of(0x0181)).orElseThrow();
  private final Signer signer = provider.signer(AlgId.of(0x0201)).orElseThrow();
  private final Verifier verifier = provider.verifier(AlgId.of(0x0201)).orElseThrow();
  private final Kdf kdf = provider.kdf(AlgId.of(0x0401)).orElseThrow();

  /** A fixed seed keeps a failure reproducible; this is test data, not key material. */
  private final Random random = new Random(0x4E4F_4445L);

  /**
   * {@code NodeId.fromSeed}: the Ed25519 private key is the seed, the X25519 private key is
   * SHA-256(seed). Through the ports: {@code deriveKeyPair(seed, none)} and {@code
   * deriveKeyPair(hash(seed), none)}.
   */
  @Test
  void fromSeed_isExpressibleThroughDeriveKeyPair() {
    for (int i = 0; i < 50; i++) {
      byte[] seed = bytes(32);

      KeyPair signing = signer.deriveKeyPair(seed, NO_LABEL);
      KeyPair encryption = x25519.deriveKeyPair(kdf.hash(seed), NO_LABEL);

      NodeId nodeId = NodeId.fromSeed(seed);
      assertThat(privateExport(signing, encryption)).isEqualTo(nodeId.exportWithPrivate());
      assertThat(publicExport(signing, encryption)).isEqualTo(nodeId.exportPublic());
    }
  }

  /** {@code NodeId.importWithPrivate} takes raw private keys: {@code keyPairFromPrivate}. */
  @Test
  void importWithPrivate_isExpressibleThroughKeyPairFromPrivate() throws Exception {
    for (int i = 0; i < 50; i++) {
      byte[] export = NodeId.generateWithSimpleKey().exportWithPrivate();

      KeyPair signing = signer.keyPairFromPrivate(Arrays.copyOfRange(export, 0, 32));
      KeyPair encryption = x25519.keyPairFromPrivate(Arrays.copyOfRange(export, 64, 96));

      assertThat(privateExport(signing, encryption)).isEqualTo(export);
      assertThat(NodeId.importWithPrivate(privateExport(signing, encryption)).exportPublic())
          .isEqualTo(publicExport(signing, encryption));
    }
  }

  @Test
  void signAndVerify_areInterchangeableWithNodeId() throws Exception {
    for (int length : new int[] {0, 1, 32, 100, 5000}) {
      byte[] seed = bytes(32);
      byte[] message = bytes(length);
      NodeId nodeId = NodeId.fromSeed(seed);
      KeyPair signing = signer.deriveKeyPair(seed, NO_LABEL);

      byte[] signature = signer.sign(signing.privateKey(), message);

      assertThat(signature).isEqualTo(nodeId.sign(message));
      assertThat(nodeId.verify(message, signature)).isTrue();
      assertThat(verifier.verify(signing.publicKey(), message, nodeId.sign(message))).isTrue();

      for (int trial = 0; trial < 20; trial++) {
        byte[] broken = signature.clone();
        broken[random.nextInt(broken.length)] ^= (byte) (1 << random.nextInt(8));
        assertThat(verifier.verify(signing.publicKey(), message, broken))
            .isEqualTo(nodeId.verify(message, broken))
            .isFalse();
      }
      for (byte[] wrongLength : new byte[][] {null, new byte[0], new byte[63], new byte[65]}) {
        assertThat(verifier.verify(signing.publicKey(), message, wrongLength))
            .isEqualTo(nodeId.verify(message, wrongLength))
            .isFalse();
      }
    }
  }

  /**
   * {@code NodeId.importPublic} rejects (with an unchecked exception from Bouncy Castle) exactly
   * the verify-key encodings that {@code Verifier.publicKey} rejects with {@code
   * InvalidKeyException}.
   */
  @Test
  void importPublic_acceptsExactlyTheVerifyKeysThePortAccepts() {
    int accepted = 0;
    int rejected = 0;
    for (int i = 0; i < 400; i++) {
      byte[] verifyKey = i < 64 ? new byte[32] : bytes(32);
      if (i < 64) {
        verifyKey[0] = (byte) i;
      }
      byte[] export = ByteBuffer.allocate(64).put(verifyKey).put(bytes(32)).array();

      boolean nodeIdAccepts;
      try {
        NodeId.importPublic(export);
        nodeIdAccepts = true;
      } catch (RuntimeException e) {
        nodeIdAccepts = false;
      }
      boolean portAccepts;
      try {
        verifier.publicKey(verifyKey);
        portAccepts = true;
      } catch (InvalidKeyException e) {
        portAccepts = false;
      }

      assertThat(portAccepts).as("verify key #%d", i).isEqualTo(nodeIdAccepts);
      if (portAccepts) {
        accepted++;
      } else {
        rejected++;
      }
    }

    assertThat(accepted).as("both outcomes occur").isGreaterThan(50);
    assertThat(rejected).as("both outcomes occur").isGreaterThan(50);
  }

  /**
   * Explicit edge cases instead of chance: for every small-order, "negative zero" and non-canonical
   * verify key the port and {@code NodeId.importPublic} decide alike — and today both refuse all of
   * them, so no such key can become an identity or verify anything.
   */
  @Test
  void importPublic_andThePortRefuseTheSameEdgeCaseVerifyKeys() {
    for (Map.Entry<String, String> edgeCase : Ed25519EdgeCases.PUBLIC_KEYS.entrySet()) {
      byte[] verifyKey = HexFormat.of().parseHex(edgeCase.getValue());
      byte[] export = ByteBuffer.allocate(64).put(verifyKey).put(bytes(32)).array();

      assertThatThrownBy(() -> NodeId.importPublic(export))
          .as("NodeId.importPublic, %s", edgeCase.getKey())
          .isInstanceOf(IllegalArgumentException.class);
      assertThatThrownBy(() -> verifier.publicKey(verifyKey))
          .as("Verifier.publicKey, %s", edgeCase.getKey())
          .isInstanceOf(InvalidKeyException.class);
    }
  }

  /**
   * The malleable twin of a valid signature (S + L instead of S, RFC 8032 section 5.1.7) is refused
   * by {@code NodeId.verify} and by the port alike.
   */
  @Test
  void verify_refusesANonCanonicalScalarLikeNodeId() throws Exception {
    for (int length : new int[] {0, 1, 32, 100}) {
      byte[] seed = bytes(32);
      byte[] message = bytes(length);
      NodeId nodeId = NodeId.fromSeed(seed);
      KeyPair signing = signer.deriveKeyPair(seed, NO_LABEL);
      byte[] signature = signer.sign(signing.privateKey(), message);
      byte[] twin = Ed25519EdgeCases.withScalarPlusGroupOrder(signature);

      assertThat(nodeId.verify(message, signature)).isTrue();
      assertThat(verifier.verify(signing.publicKey(), message, signature)).isTrue();
      assertThat(nodeId.verify(message, twin)).isFalse();
      assertThat(verifier.verify(signing.publicKey(), message, twin)).isFalse();
    }
  }

  private static byte[] privateExport(KeyPair signing, KeyPair encryption) {
    return ByteBuffer.allocate(128)
        .put(signing.privateKey().bytes())
        .put(signing.publicKey().bytes())
        .put(encryption.privateKey().bytes())
        .put(encryption.publicKey().bytes())
        .array();
  }

  private static byte[] publicExport(KeyPair signing, KeyPair encryption) {
    return ByteBuffer.allocate(64)
        .put(signing.publicKey().bytes())
        .put(encryption.publicKey().bytes())
        .array();
  }

  private byte[] bytes(int length) {
    byte[] bytes = new byte[length];
    random.nextBytes(bytes);
    return bytes;
  }
}
