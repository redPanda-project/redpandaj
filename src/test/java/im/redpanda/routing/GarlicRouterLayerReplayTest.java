package im.redpanda.routing;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.Command;
import im.redpanda.core.ServerContext;
import im.redpanda.crypto.suite.OnionSuite;
import im.redpanda.crypto.suite.Protocol23Suites;
import im.redpanda.identity.KademliaId;
import im.redpanda.mailbox.OhId;
import im.redpanda.mailbox.OutboundHandleStore;
import im.redpanda.mailbox.OutboundMailboxStore;
import im.redpanda.mailbox.OutboundService;
import im.redpanda.mailbox.OutboundStore;
import im.redpanda.transport.InboundCommandProcessor;
import im.redpanda.transport.Peer;
import im.redpanda.transport.PeerTestSupport;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.util.Arrays;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * T210: a layer addressed to this node is deduplicated on the values the sender fixed inside the
 * layer (ephemeral public key + nonce), in addition to the {@code packet_id} dedup. The same layer
 * body re-wrapped with a new {@code packet_id} and new padding is dropped; fresh encryptions are
 * processed; layers that do not authenticate leave no entry behind.
 *
 * <p>{@link GMStoreManager} is static state shared by all tests of a fork, so every test builds
 * fresh layers (fresh ephemeral keys and nonces, random packet ids) and only compares size deltas.
 */
class GarlicRouterLayerReplayTest {

  private static final OnionSuite SUITE = Protocol23Suites.onion();

  private static final SecureRandom RANDOM = new SecureRandom();

  private ServerContext relay;
  private ServerContext next;
  private InboundCommandProcessor relayProcessor;
  private OutboundMailboxStore relayMailbox;
  private OhId ohId;

  @BeforeEach
  void setUp() {
    relay = ServerContext.buildDefaultServerContext();
    OutboundStore store = OutboundStore.inMemory();
    OutboundHandleStore handleStore = store.handles();
    relayMailbox = store.mailbox();
    relay.setOutboundService(new OutboundService(store, relay.getOwnNodeId()));
    relayProcessor = new InboundCommandProcessor(relay);

    next = ServerContext.buildDefaultServerContext();
    next.setOutboundService(new OutboundService(OutboundStore.inMemory(), next.getOwnNodeId()));

    byte[] ohIdBytes = new byte[KademliaId.ID_LENGTH_BYTES];
    RANDOM.nextBytes(ohIdBytes);
    ohId = OhId.fromBytes(ohIdBytes);
    long now = System.currentTimeMillis();
    handleStore.put(ohId, new OutboundHandleStore.HandleRecord(new byte[65], now, now + 60_000));
  }

  @Test
  void deliverLayer_resentWithNewPacketId_isDepositedOnlyOnce() throws Exception {
    byte[] body = deliverBody("deliver once".getBytes(StandardCharsets.UTF_8), relay);
    byte[] first = packet(relay, body);
    byte[] resent = packet(relay, body);
    assertThat(packetId(resent)).isNotEqualTo(packetId(first));
    assertThat(Arrays.copyOfRange(resent, 25 + body.length, resent.length))
        .as("the re-sent packet carries new padding")
        .isNotEqualTo(Arrays.copyOfRange(first, 25 + body.length, first.length));

    handle(first);
    assertThat(relayMailbox.fetchMessages(ohId, 10, 0)).hasSize(1);

    handle(resent);
    assertThat(relayMailbox.fetchMessages(ohId, 10, 0))
        .as("the same layer under a new packet_id must not be deposited again")
        .hasSize(1);
  }

  @Test
  void forwardLayer_resentWithNewPacketId_isForwardedOnlyOnce() throws Exception {
    Peer relayToNext = connect(relay, next);
    byte[] inner = deliverBody(new byte[16], next);
    byte[] body = forwardBody(relay, next, inner);

    handle(packet(relay, body));
    byte[] forwarded = readV2Frame(relayToNext);
    assertThat(FlaschenpostV2.parse(SUITE, forwarded).getNextHop()).isEqualTo(next.getOwnNodeId());

    handle(packet(relay, body));
    assertThat(hasOutput(relayToNext))
        .as("the same forward layer under a new packet_id must not be forwarded again")
        .isFalse();
  }

  @Test
  void freshEncryptionsOfTheSamePlaintext_areBothProcessed() throws Exception {
    byte[] payload = "same plaintext".getBytes(StandardCharsets.UTF_8);

    handle(packet(relay, deliverBody(payload, relay)));
    handle(packet(relay, deliverBody(payload, relay)));

    assertThat(relayMailbox.fetchMessages(ohId, 10, 0)).hasSize(2);
  }

  @Test
  void unauthenticatedLayer_leavesNoLayerEntry() throws Exception {
    // layer encrypted for another node but addressed to the relay: decryption fails
    byte[] foreign = deliverBody(new byte[8], next);
    int before = GMStoreManager.layerEntryCount();
    handle(FlaschenpostV2.buildPacket(SUITE, RANDOM.nextInt(), relay.getOwnNodeId(), foreign));
    assertThat(GMStoreManager.layerEntryCount())
        .as("a layer that does not authenticate must not be recorded")
        .isEqualTo(before);
  }

  @Test
  void tamperedCopyWithTheSameKeyAndNonce_doesNotBlockTheGenuineLayer() throws Exception {
    byte[] genuine = deliverBody("genuine".getBytes(StandardCharsets.UTF_8), relay);
    byte[] tampered = genuine.clone();
    tampered[tampered.length - 1] ^= 0x01; // last tag byte: same ephemeral key and nonce

    int before = GMStoreManager.layerEntryCount();
    handle(packet(relay, tampered));
    assertThat(GMStoreManager.layerEntryCount()).isEqualTo(before);
    assertThat(relayMailbox.fetchMessages(ohId, 10, 0)).isEmpty();

    handle(packet(relay, genuine));
    assertThat(relayMailbox.fetchMessages(ohId, 10, 0)).hasSize(1);
  }

  @Test
  void layerEntries_expireWithTheDedupWindow() throws Exception {
    byte[] body = deliverBody(new byte[4], relay);
    handle(packet(relay, body));
    assertThat(GMStoreManager.layerEntryCount()).isPositive();

    long now = System.currentTimeMillis();
    GMStoreManager.cleanUp(now);
    assertThat(GMStoreManager.layerEntryCount()).as("entries inside the window stay").isPositive();
    handle(packet(relay, body));
    assertThat(relayMailbox.fetchMessages(ohId, 10, 0)).hasSize(1);

    // a duplicate refreshes its entry (like putV2), so expire relative to the last handled packet
    long afterLastPacket = System.currentTimeMillis();
    GMStoreManager.cleanUp(afterLastPacket + GMStoreManager.REMOVE_AFTER_MILLISECONDS + 1);
    assertThat(GMStoreManager.layerEntryCount()).isZero();
  }

  // --- fixtures ---

  private void handle(byte[] packet) {
    relayProcessor.parseCommand(
        Command.FLASCHENPOST_V2, buildFrame(packet), sender(relay, 9000 + RANDOM.nextInt(1000)));
  }

  /** A CMD_DELIVER layer body (to {@link #ohId}) encrypted for {@code hop}. */
  private byte[] deliverBody(byte[] payload, ServerContext hop) throws Exception {
    ByteBuffer deliver = ByteBuffer.allocate(1 + KademliaId.ID_LENGTH_BYTES + 4 + payload.length);
    deliver.put(FlaschenpostV2.CMD_DELIVER);
    ohId.writeTo(deliver);
    deliver.putInt(payload.length);
    deliver.put(payload);
    return FlaschenpostV2.encryptLayer(
        SUITE, hop.getNodeId().encryptionPublicKey(), hop.getOwnNodeId(), deliver.array());
  }

  /** A CMD_FORWARD layer body for {@code hop} carrying {@code inner} toward {@code innerHop}. */
  private static byte[] forwardBody(ServerContext hop, ServerContext innerHop, byte[] inner)
      throws Exception {
    ByteBuffer forward = ByteBuffer.allocate(1 + KademliaId.ID_LENGTH_BYTES + inner.length);
    forward.put(FlaschenpostV2.CMD_FORWARD);
    forward.put(innerHop.getOwnNodeId().getBytes());
    forward.put(inner);
    return FlaschenpostV2.encryptLayer(
        SUITE, hop.getNodeId().encryptionPublicKey(), hop.getOwnNodeId(), forward.array());
  }

  /** Wraps a layer body into a packet with a random packet_id and random padding. */
  private static byte[] packet(ServerContext nextHop, byte[] body) {
    return FlaschenpostV2.buildPacket(SUITE, RANDOM.nextInt(), nextHop.getOwnNodeId(), body);
  }

  private static int packetId(byte[] packet) {
    return FlaschenpostV2.parse(SUITE, packet).getPacketId();
  }

  private static ByteBuffer buildFrame(byte[] payload) {
    ByteBuffer buf = ByteBuffer.allocate(4 + payload.length);
    buf.putInt(payload.length);
    buf.put(payload);
    buf.flip();
    return buf;
  }

  private static Peer connect(ServerContext host, ServerContext target) {
    Peer peer = new Peer("127.0.0.1", 9500, target.getNodeId());
    peer.setConnected(true);
    PeerTestSupport.initWriteBuffer(peer, 65536);
    host.getPeerList().add(peer);
    return peer;
  }

  private static Peer sender(ServerContext host, int port) {
    Peer peer = new Peer("127.0.0.1", port, host.getNodeId());
    peer.setConnected(true);
    PeerTestSupport.initWriteBuffer(peer, 65536);
    host.getPeerList().add(peer);
    return peer;
  }

  private static byte[] readV2Frame(Peer peer) {
    ByteBuffer out = PeerTestSupport.writeBuffer(peer);
    out.flip();
    assertThat(out.hasRemaining()).as("expected a forwarded FLASCHENPOST_V2 frame").isTrue();
    assertThat(out.get()).isEqualTo(Command.FLASCHENPOST_V2);
    byte[] packet = new byte[out.getInt()];
    out.get(packet);
    assertThat(out.hasRemaining()).as("exactly one frame expected").isFalse();
    out.clear();
    return packet;
  }

  private static boolean hasOutput(Peer peer) {
    ByteBuffer out = PeerTestSupport.writeBuffer(peer);
    out.flip();
    boolean remaining = out.hasRemaining();
    out.clear();
    return remaining;
  }
}
