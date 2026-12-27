package im.redpanda.routing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import im.redpanda.core.ServerContext;
import im.redpanda.crypto.suite.OnionSuite;
import im.redpanda.crypto.suite.Protocol23Suites;
import im.redpanda.identity.KademliaId;
import java.nio.ByteBuffer;
import java.security.InvalidKeyException;
import java.security.SecureRandom;
import org.junit.jupiter.api.Test;

/**
 * Regression tests for L2 (bug hunt 2026-07-26) on the packet-parsing paths: a garlic message or
 * flaschenpost layer whose ephemeral X25519 key is a small-order point must be dropped like any
 * other bad packet. Before the check in the key agreement ({@code CryptoUtils.x25519}, now the
 * {@code DiffieHellman} port), BouncyCastle's own contributory-behaviour failure surfaced as an
 * unchecked {@link IllegalStateException} — these paths catch only {@code
 * GeneralSecurityException}, so a remote peer could throw an unchecked exception onto a reader
 * thread with a 32-byte payload.
 */
class GarlicMessageDegenerateKeyTest {

  private static final OnionSuite SUITE = Protocol23Suites.onion();

  private static final SecureRandom RANDOM = new SecureRandom();

  @Test
  void garlicMessageWithDegenerateEphemeralKey_isDroppedWithoutThrowing() {
    ServerContext serverContext = ServerContext.buildDefaultServerContext();

    GarlicMessage message =
        new GarlicMessage(
            serverContext, buildPacketWithZeroEphemeralKey(serverContext.getOwnNodeId()));

    assertThat(message.isTargetedToUs()).isTrue();
    assertThatCode(message::parseContent).doesNotThrowAnyException();
    assertThat(message.getGMContent()).isEmpty();
  }

  @Test
  void decryptPayload_reportsTheDegenerateKeyAsAnInvalidKey() {
    ServerContext serverContext = ServerContext.buildDefaultServerContext();

    GarlicMessage message =
        new GarlicMessage(
            serverContext, buildPacketWithZeroEphemeralKey(serverContext.getOwnNodeId()));

    assertThatThrownBy(message::decryptPayload).isInstanceOf(InvalidKeyException.class);
  }

  @Test
  void flaschenpostLayerWithDegenerateEphemeralKey_isDroppedWithoutThrowing() {
    ServerContext serverContext = ServerContext.buildDefaultServerContext();

    // a well-formed MS04 layer body whose ephemeral_pub is an all-zero (degenerate) point
    byte[] ciphertext = new byte[64];
    RANDOM.nextBytes(ciphertext);
    ByteBuffer body =
        ByteBuffer.allocate(FlaschenpostV2.bodyHeaderLength(SUITE) + ciphertext.length);
    byte[] nonce = new byte[SUITE.aead().nonceLength()];
    RANDOM.nextBytes(nonce);
    body.put(nonce);
    body.put(new byte[SUITE.keyAgreement().publicKeyLength()]);
    body.putInt(ciphertext.length);
    body.put(ciphertext);

    byte[] packet =
        FlaschenpostV2.buildPacket(
            SUITE, RANDOM.nextInt(), serverContext.getOwnNodeId(), body.array());

    assertThatCode(() -> GarlicRouter.handle(serverContext, packet)).doesNotThrowAnyException();
  }

  /**
   * Builds a syntactically valid garlic-message v2 packet addressed to {@code destination} whose
   * ephemeral public key is the all-zero point. The ciphertext is random — the key agreement fails
   * long before the GCM tag is ever checked.
   */
  private static byte[] buildPacketWithZeroEphemeralKey(KademliaId destination) {
    byte[] nonce = new byte[SUITE.aead().nonceLength()];
    RANDOM.nextBytes(nonce);
    byte[] ciphertext = new byte[SUITE.aead().tagLength() + 16];
    RANDOM.nextBytes(ciphertext);

    int overallLength =
        1
            + 4
            + KademliaId.ID_LENGTH_BYTES
            + SUITE.aead().nonceLength()
            + SUITE.keyAgreement().publicKeyLength()
            + 4
            + ciphertext.length;

    ByteBuffer packet = ByteBuffer.allocate(overallLength);
    packet.put(GarlicMessage.VERSION);
    packet.putInt(overallLength - 1 - 4);
    packet.put(destination.getBytes());
    packet.put(nonce);
    packet.put(new byte[SUITE.keyAgreement().publicKeyLength()]); // degenerate ephemeral key
    packet.putInt(ciphertext.length);
    packet.put(ciphertext);
    return packet.array();
  }

  /** Sanity: the all-zero point really is rejected by the primitive this test relies on. */
  @Test
  void allZeroPointIsRejectedByTheAgreement() {
    ServerContext serverContext = ServerContext.buildDefaultServerContext();
    assertThatThrownBy(
            () ->
                SUITE
                    .keyAgreement()
                    .agree(
                        serverContext.getNodeId().encryptionPrivateKey(),
                        SUITE
                            .keyAgreement()
                            .publicKey(new byte[SUITE.keyAgreement().publicKeyLength()])))
        .isInstanceOf(InvalidKeyException.class);
  }
}
