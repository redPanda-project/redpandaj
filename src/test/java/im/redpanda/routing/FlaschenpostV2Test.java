package im.redpanda.routing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import im.redpanda.crypto.AeadAuthenticationException;
import im.redpanda.crypto.suite.OnionSuite;
import im.redpanda.crypto.suite.Protocol23Suites;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.NodeId;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import org.junit.jupiter.api.Test;

/** MS04: Flaschenpost v2 packet format — fixed 2048-byte size, layer crypto, validation. */
class FlaschenpostV2Test {

  private static final OnionSuite SUITE = Protocol23Suites.onion();

  private static final SecureRandom RANDOM = new SecureRandom();

  @Test
  void wireFormatConstants_areLocked() {
    // these constants are the wire format — changing them breaks frontend interop
    assertThat(FlaschenpostV2.PACKET_SIZE).isEqualTo(2048);
    assertThat(SUITE.cellSize()).isEqualTo(2048);
    assertThat(FlaschenpostV2.headerLength(SUITE)).isEqualTo(73);
    assertThat(FlaschenpostV2.bodyHeaderLength(SUITE)).isEqualTo(48);
    assertThat(FlaschenpostV2.maxCiphertextLength(SUITE)).isEqualTo(1975);
    assertThat(FlaschenpostV2.minCiphertextLength(SUITE)).isEqualTo(17);
    assertThat(FlaschenpostV2.HKDF_INFO)
        .isEqualTo("flaschenpost-v2".getBytes(StandardCharsets.US_ASCII));
  }

  @Test
  void encryptBuildParseDecrypt_roundTrip() throws Exception {
    NodeId hop = NodeId.generateWithSimpleKey();
    byte[] plaintext = "layer plaintext".getBytes(StandardCharsets.UTF_8);

    byte[] body =
        FlaschenpostV2.encryptLayer(
            SUITE, hop.encryptionPublicKey(), hop.getKademliaId(), plaintext);
    int packetId = RANDOM.nextInt();
    byte[] packet = FlaschenpostV2.buildPacket(SUITE, packetId, hop.getKademliaId(), body);

    assertThat(packet).hasSize(FlaschenpostV2.PACKET_SIZE);

    FlaschenpostV2 parsed = FlaschenpostV2.parse(SUITE, packet);
    assertThat(parsed).isNotNull();
    assertThat(parsed.getPacketId()).isEqualTo(packetId);
    assertThat(parsed.getNextHop()).isEqualTo(hop.getKademliaId());
    assertThat(parsed.decryptLayer(hop.encryptionPrivateKey())).isEqualTo(plaintext);
  }

  @Test
  void decryptLayer_withWrongKey_throwsAeadBadTag() throws Exception {
    NodeId hop = NodeId.generateWithSimpleKey();
    NodeId other = NodeId.generateWithSimpleKey();
    byte[] body =
        FlaschenpostV2.encryptLayer(
            SUITE, hop.encryptionPublicKey(), hop.getKademliaId(), new byte[32]);
    FlaschenpostV2 parsed =
        FlaschenpostV2.parse(
            SUITE, FlaschenpostV2.buildPacket(SUITE, 1, hop.getKademliaId(), body));

    assertThatThrownBy(() -> parsed.decryptLayer(other.encryptionPrivateKey()))
        .isInstanceOf(AeadAuthenticationException.class);
  }

  @Test
  void decryptLayer_withTamperedNextHop_throwsAeadBadTag() throws Exception {
    // the next_hop is the AAD: redirecting a packet to another relay must break authentication
    NodeId hop = NodeId.generateWithSimpleKey();
    byte[] body =
        FlaschenpostV2.encryptLayer(
            SUITE, hop.encryptionPublicKey(), hop.getKademliaId(), new byte[32]);
    KademliaId otherId = NodeId.generateWithSimpleKey().getKademliaId();
    FlaschenpostV2 redirected =
        FlaschenpostV2.parse(SUITE, FlaschenpostV2.buildPacket(SUITE, 1, otherId, body));

    assertThatThrownBy(() -> redirected.decryptLayer(hop.encryptionPrivateKey()))
        .isInstanceOf(AeadAuthenticationException.class);
  }

  @Test
  void parse_rejectsMalformedPackets() {
    NodeId hop = NodeId.generateWithSimpleKey();

    // wrong total size
    assertThat(FlaschenpostV2.parse(SUITE, new byte[100])).isNull();
    assertThat(FlaschenpostV2.parse(SUITE, new byte[FlaschenpostV2.PACKET_SIZE + 1])).isNull();
    assertThat(FlaschenpostV2.parse(SUITE, null)).isNull();

    // wrong version byte
    byte[] packet = validPacket(hop);
    packet[0] = 0x01;
    assertThat(FlaschenpostV2.parse(SUITE, packet)).isNull();

    // ciphertext length out of bounds
    packet = validPacket(hop);
    java.nio.ByteBuffer.wrap(packet).putInt(69, FlaschenpostV2.maxCiphertextLength(SUITE) + 1);
    assertThat(FlaschenpostV2.parse(SUITE, packet)).isNull();
    java.nio.ByteBuffer.wrap(packet).putInt(69, FlaschenpostV2.minCiphertextLength(SUITE) - 1);
    assertThat(FlaschenpostV2.parse(SUITE, packet)).isNull();
  }

  @Test
  void buildPacket_rejectsInvalidBodyLength() {
    KademliaId nextHop = NodeId.generateWithSimpleKey().getKademliaId();
    int maxBody = FlaschenpostV2.PACKET_SIZE - 1 - 4 - KademliaId.ID_LENGTH_BYTES;

    assertThatThrownBy(() -> FlaschenpostV2.buildPacket(SUITE, 1, nextHop, new byte[maxBody + 1]))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(
            () ->
                FlaschenpostV2.buildPacket(
                    SUITE,
                    1,
                    nextHop,
                    new byte
                        [FlaschenpostV2.bodyHeaderLength(SUITE)
                            + FlaschenpostV2.minCiphertextLength(SUITE)
                            - 1]))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void buildPacket_withMaximumBody_isExactlyPacketSize() throws Exception {
    // a full-size layer: ciphertext fills the packet completely, zero padding
    NodeId hop = NodeId.generateWithSimpleKey();
    byte[] plaintext =
        new byte[FlaschenpostV2.maxCiphertextLength(SUITE) - 16]; // max ct minus GCM tag = 1959
    byte[] body =
        FlaschenpostV2.encryptLayer(
            SUITE, hop.encryptionPublicKey(), hop.getKademliaId(), plaintext);
    byte[] packet = FlaschenpostV2.buildPacket(SUITE, 7, hop.getKademliaId(), body);

    assertThat(packet).hasSize(FlaschenpostV2.PACKET_SIZE);
    FlaschenpostV2 parsed = FlaschenpostV2.parse(SUITE, packet);
    assertThat(parsed).isNotNull();
    assertThat(parsed.decryptLayer(hop.encryptionPrivateKey())).isEqualTo(plaintext);
  }

  private static byte[] validPacket(NodeId hop) {
    try {
      byte[] body =
          FlaschenpostV2.encryptLayer(
              SUITE, hop.encryptionPublicKey(), hop.getKademliaId(), new byte[32]);
      return FlaschenpostV2.buildPacket(SUITE, RANDOM.nextInt(), hop.getKademliaId(), body);
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }
}
