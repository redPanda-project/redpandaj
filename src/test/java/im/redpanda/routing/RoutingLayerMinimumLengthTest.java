package im.redpanda.routing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import im.redpanda.core.Command;
import im.redpanda.core.ServerContext;
import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.suite.OnionSuite;
import im.redpanda.crypto.suite.Protocol23Suites;
import im.redpanda.identity.KademliaId;
import im.redpanda.transport.Peer;
import im.redpanda.transport.PeerTestSupport;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.security.SecureRandom;
import java.util.Arrays;
import org.junit.jupiter.api.Test;

/**
 * The lower length bounds of the routing codecs, which now come from the onion suite instead of
 * constants: the exact minimum is accepted and one byte less is refused, as before MS-CA phase 1
 * (commit {@code 0bcb045}). An off-by-one in a bound read from the suite would otherwise go
 * unnoticed, because the other tests use comfortable lengths.
 */
class RoutingLayerMinimumLengthTest {

  private static final OnionSuite SUITE = Protocol23Suites.onion();

  private static final SecureRandom RANDOM = new SecureRandom();

  /**
   * A garlic message whose encrypted part is exactly the tag, i.e. an empty plaintext, passes the
   * length check of the parser and authenticates. What happens then is today's behaviour, pinned as
   * it is: the content parser reads the number of nested messages from the empty plaintext and the
   * {@link BufferUnderflowException} leaves {@code GMParser.parse} — the old code did the same
   * (same bound {@code encryptedLength < tag length}, same uncaught {@code getInt()}).
   */
  @Test
  void garlicMessageWithExactlyTheTagAsCiphertext_isAcceptedByTheParserAndAuthenticates()
      throws Exception {
    ServerContext serverContext = ServerContext.buildDefaultServerContext();
    byte[] wire = garlicMessageTo(serverContext, new byte[0]);
    int tagLength = SUITE.aead().tagLength();
    assertThat(encryptedLengthOf(wire)).isEqualTo(tagLength).isEqualTo(16);

    GarlicMessage message = new GarlicMessage(serverContext, wire);

    assertThat(message.isTargetedToUs()).isTrue();
    assertThat(message.decryptPayload()).isEmpty();
    assertThatThrownBy(message::parseContent).isExactlyInstanceOf(BufferUnderflowException.class);
    assertThat(message.getGMContent()).isEmpty();

    byte[] second = garlicMessageTo(serverContext, new byte[0]);
    assertThatThrownBy(() -> GMParser.parse(serverContext, second))
        .isExactlyInstanceOf(BufferUnderflowException.class);
  }

  /** One byte less than the tag is refused by the parser; {@code GMParser} drops the packet. */
  @Test
  void garlicMessageWithLessThanTheTagAsCiphertext_isRefusedByTheParser() throws Exception {
    ServerContext serverContext = ServerContext.buildDefaultServerContext();
    byte[] tagOnly = garlicMessageTo(serverContext, new byte[0]);
    // the same message with the last byte of the tag cut off and both length fields adjusted
    byte[] wire = Arrays.copyOf(tagOnly, tagOnly.length - 1);
    ByteBuffer.wrap(wire).putInt(1, wire.length - 1 - 4);
    int tagLength = SUITE.aead().tagLength();
    ByteBuffer.wrap(wire).putInt(wire.length - (tagLength - 1) - 4, tagLength - 1);

    assertThatThrownBy(() -> new GarlicMessage(serverContext, wire))
        .isExactlyInstanceOf(RuntimeException.class)
        .hasMessage("invalid garlic message ciphertext length: 15");
    assertThat(GMParser.parse(serverContext, wire)).isNull();
  }

  /**
   * A {@code CMD_FORWARD} layer of exactly the minimum length — command, next hop, body header and
   * the smallest ciphertext; 86 bytes with the onion suite of protocol 23 — is rebuilt into a full
   * cell and forwarded to the inner next hop.
   */
  @Test
  void forwardLayerOfExactlyTheMinimumLength_isRebuiltAndForwarded() throws Exception {
    ServerContext relay = ServerContext.buildDefaultServerContext();
    ServerContext next = ServerContext.buildDefaultServerContext();
    Peer toNext = connect(relay, next, 9461);
    int minimum = minimumForwardLayerLength();
    assertThat(minimum).isEqualTo(86);
    byte[] forward = forwardLayer(next.getOwnNodeId(), minimum);

    GarlicRouter.handle(relay, packetFor(relay, forward));

    ByteBuffer out = PeerTestSupport.writeBuffer(toNext);
    out.flip();
    assertThat(out.hasRemaining()).as("the minimal forward layer is forwarded").isTrue();
    assertThat(out.get()).isEqualTo(Command.FLASCHENPOST_V2);
    byte[] rebuilt = new byte[out.getInt()];
    out.get(rebuilt);
    assertThat(out.hasRemaining()).isFalse();
    assertThat(rebuilt).hasSize(SUITE.cellSize());
    FlaschenpostV2 parsed = FlaschenpostV2.parse(SUITE, rebuilt);
    assertThat(parsed).isNotNull();
    assertThat(parsed.getNextHop()).isEqualTo(next.getOwnNodeId());
    // the inner layer body travels on unchanged, right behind version, packet_id and next_hop
    int prefix = 1 + 4 + KademliaId.ID_LENGTH_BYTES;
    int innerBodyLength = minimum - 1 - KademliaId.ID_LENGTH_BYTES;
    assertThat(Arrays.copyOfRange(rebuilt, prefix, prefix + innerBodyLength))
        .isEqualTo(Arrays.copyOfRange(forward, 1 + KademliaId.ID_LENGTH_BYTES, forward.length));
  }

  /** One byte below the minimum the layer is dropped: nothing is forwarded, nothing is thrown. */
  @Test
  void forwardLayerOneByteBelowTheMinimum_isDropped() throws Exception {
    ServerContext relay = ServerContext.buildDefaultServerContext();
    ServerContext next = ServerContext.buildDefaultServerContext();
    Peer toNext = connect(relay, next, 9462);
    byte[] forward = forwardLayer(next.getOwnNodeId(), minimumForwardLayerLength() - 1);
    assertThat(forward).hasSize(85);

    GarlicRouter.handle(relay, packetFor(relay, forward));

    ByteBuffer out = PeerTestSupport.writeBuffer(toNext);
    out.flip();
    assertThat(out.hasRemaining()).as("a too short forward layer is not forwarded").isFalse();
  }

  private static int minimumForwardLayerLength() {
    return 1
        + KademliaId.ID_LENGTH_BYTES
        + FlaschenpostV2.bodyHeaderLength(SUITE)
        + FlaschenpostV2.minCiphertextLength(SUITE);
  }

  /**
   * A {@code CMD_FORWARD} layer plaintext of the given total length: {@code [1 cmd][20
   * next_hop][nonce][ephemeral_pub][4 ct_len][ct]}, the inner ciphertext being random bytes that
   * fill the rest (the relay does not look into it).
   */
  private static byte[] forwardLayer(KademliaId innerNextHop, int length) {
    int innerCiphertextLength =
        length - 1 - KademliaId.ID_LENGTH_BYTES - FlaschenpostV2.bodyHeaderLength(SUITE);
    ByteBuffer forward = ByteBuffer.allocate(length);
    forward.put(FlaschenpostV2.CMD_FORWARD);
    forward.put(innerNextHop.getBytes());
    forward.put(random(SUITE.aead().nonceLength()));
    forward.put(random(SUITE.keyAgreement().publicKeyLength()));
    forward.putInt(innerCiphertextLength);
    forward.put(random(innerCiphertextLength));
    assertThat(forward.hasRemaining()).isFalse();
    return forward.array();
  }

  /** A full cell addressed to {@code relay} whose one layer decrypts to {@code layerPlaintext}. */
  private static byte[] packetFor(ServerContext relay, byte[] layerPlaintext) throws Exception {
    byte[] body =
        FlaschenpostV2.encryptLayer(
            SUITE, relay.getNodeId().encryptionPublicKey(), relay.getOwnNodeId(), layerPlaintext);
    return FlaschenpostV2.buildPacket(SUITE, RANDOM.nextInt(), relay.getOwnNodeId(), body);
  }

  /** Adds a connected peer object representing {@code target} to {@code host}'s peer list. */
  private static Peer connect(ServerContext host, ServerContext target, int port) {
    Peer peer = new Peer("127.0.0.1", port, target.getNodeId());
    peer.setConnected(true);
    PeerTestSupport.initWriteBuffer(peer, 65536);
    host.getPeerList().add(peer);
    return peer;
  }

  /** The wire form of a garlic message to {@code recipient} with the given layer plaintext. */
  private static byte[] garlicMessageTo(ServerContext recipient, byte[] plaintext)
      throws Exception {
    KademliaId destination = recipient.getOwnNodeId();
    KeyPair ephemeral = SUITE.keyAgreement().generateKeyPair();
    byte[] ephemeralPublicKey = ephemeral.publicKey().bytes();
    byte[] nonce = random(SUITE.aead().nonceLength());
    byte[] sealed =
        GarlicMessage.sealLayer(
            SUITE,
            ephemeral.privateKey(),
            ephemeralPublicKey,
            recipient.getNodeId().encryptionPublicKey(),
            nonce,
            plaintext,
            destination.getBytes());

    int overallLength =
        1
            + 4
            + KademliaId.ID_LENGTH_BYTES
            + nonce.length
            + ephemeralPublicKey.length
            + 4
            + sealed.length;
    ByteBuffer wire = ByteBuffer.allocate(overallLength);
    wire.put(GarlicMessage.VERSION);
    wire.putInt(overallLength - 1 - 4);
    wire.put(destination.getBytes());
    wire.put(nonce);
    wire.put(ephemeralPublicKey);
    wire.putInt(sealed.length);
    wire.put(sealed);
    return wire.array();
  }

  /** The {@code ciphertextLen} field of a garlic message whose ciphertext ends the message. */
  private static int encryptedLengthOf(byte[] wire) {
    int headerLength =
        1
            + 4
            + KademliaId.ID_LENGTH_BYTES
            + SUITE.aead().nonceLength()
            + SUITE.keyAgreement().publicKeyLength();
    return ByteBuffer.wrap(wire).getInt(headerLength);
  }

  private static byte[] random(int length) {
    byte[] bytes = new byte[length];
    RANDOM.nextBytes(bytes);
    return bytes;
  }
}
