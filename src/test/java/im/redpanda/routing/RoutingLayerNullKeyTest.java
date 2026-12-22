package im.redpanda.routing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.suite.OnionSuite;
import im.redpanda.crypto.suite.Protocol23Suites;
import im.redpanda.golden.GoldenRandom;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.NodeId;
import org.junit.jupiter.api.Test;

/**
 * A missing ({@code null}) key in the layer crypto of the routing context is a programming error
 * and fails with a {@link NullPointerException}, as it did when the code called BouncyCastle
 * directly (commit {@code 0bcb045}). Without the explicit checks the key agreement port would
 * answer with its checked {@code InvalidKeyException}, which the callers treat as "bad packet from
 * the network": a quiet drop in {@code GarlicRouter} and {@code GarlicMessage.parseContent}, an
 * {@code IllegalStateException} for a bad key in {@code GarlicMessage.computeContent}.
 */
class RoutingLayerNullKeyTest {

  private static final OnionSuite SUITE = Protocol23Suites.onion();

  private static final byte[] PLAINTEXT = {FlaschenpostV2.CMD_DELIVER, 1, 2, 3};

  /**
   * The old code drew the nonce and the ephemeral key before BouncyCastle stumbled over the missing
   * hop key. The amount of randomness a call consumes is frozen behaviour (PLAN §2.8), so the
   * failure must still come after both draws: 12 + 32 bytes with the onion suite of protocol 23.
   */
  @Test
  void encryptLayer_withoutAHopKey_failsAfterTheNonceAndTheEphemeralKeyWereDrawn() {
    KademliaId hopId = NodeId.generateWithSimpleKey().getKademliaId();
    int nonceAndEphemeralKey = SUITE.aead().nonceLength() + SUITE.keyAgreement().privateKeyLength();

    try (GoldenRandom.Session session =
        GoldenRandom.activate("RoutingLayerNullKeyTest.encryptLayer")) {
      assertThatThrownBy(() -> FlaschenpostV2.encryptLayer(SUITE, null, hopId, PLAINTEXT))
          .isExactlyInstanceOf(NullPointerException.class);

      assertThat(session.bytesDrawn()).isEqualTo(44).isEqualTo(nonceAndEphemeralKey);
    }
  }

  @Test
  void decryptLayer_withoutAKey_isANullPointerException() throws Exception {
    NodeId hop = NodeId.generateWithSimpleKey();
    byte[] body =
        FlaschenpostV2.encryptLayer(
            SUITE, hop.encryptionPublicKey(), hop.getKademliaId(), PLAINTEXT);
    FlaschenpostV2 packet =
        FlaschenpostV2.parse(
            SUITE, FlaschenpostV2.buildPacket(SUITE, 7, hop.getKademliaId(), body));

    assertThatThrownBy(() -> packet.decryptLayer(null))
        .isExactlyInstanceOf(NullPointerException.class);
    assertThat(packet.decryptLayer(hop.encryptionPrivateKey())).isEqualTo(PLAINTEXT);
  }

  @Test
  void sealLayer_withoutARecipientKey_isANullPointerException() {
    KeyPair ephemeral = SUITE.keyAgreement().generateKeyPair();
    byte[] nonce = new byte[SUITE.aead().nonceLength()];
    byte[] aad = new byte[KademliaId.ID_LENGTH_BYTES];

    assertThatThrownBy(
            () ->
                GarlicMessage.sealLayer(
                    SUITE,
                    ephemeral.privateKey(),
                    ephemeral.publicKey().bytes(),
                    null,
                    nonce,
                    PLAINTEXT,
                    aad))
        .isExactlyInstanceOf(NullPointerException.class);
  }

  @Test
  void openLayer_withoutAnOwnKey_isANullPointerException() throws Exception {
    NodeId recipient = NodeId.generateWithSimpleKey();
    KeyPair ephemeral = SUITE.keyAgreement().generateKeyPair();
    byte[] ephemeralPublicKey = ephemeral.publicKey().bytes();
    byte[] nonce = new byte[SUITE.aead().nonceLength()];
    byte[] aad = new byte[KademliaId.ID_LENGTH_BYTES];
    byte[] sealed =
        GarlicMessage.sealLayer(
            SUITE,
            ephemeral.privateKey(),
            ephemeralPublicKey,
            recipient.encryptionPublicKey(),
            nonce,
            PLAINTEXT,
            aad);

    assertThatThrownBy(
            () -> GarlicMessage.openLayer(SUITE, null, ephemeralPublicKey, nonce, sealed, aad))
        .isExactlyInstanceOf(NullPointerException.class);
    assertThat(
            GarlicMessage.openLayer(
                SUITE, recipient.encryptionPrivateKey(), ephemeralPublicKey, nonce, sealed, aad))
        .isEqualTo(PLAINTEXT);
  }
}
