package im.redpanda.routing;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.Command;
import im.redpanda.core.ServerContext;
import im.redpanda.crypto.suite.OnionSuite;
import im.redpanda.crypto.suite.Protocol23Suites;
import im.redpanda.identity.KademliaId;
import im.redpanda.mailbox.OhDht;
import im.redpanda.mailbox.OhId;
import im.redpanda.mailbox.OutboundHandleStore;
import im.redpanda.mailbox.OutboundMailboxStore;
import im.redpanda.mailbox.OutboundService;
import im.redpanda.mailbox.OutboundStore;
import im.redpanda.outbound.v1.MailItem;
import im.redpanda.proto.FlaschenpostPut;
import im.redpanda.transport.InboundCommandProcessor;
import im.redpanda.transport.Peer;
import im.redpanda.transport.PeerTestSupport;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * MS04 acceptance: a 3-layer Flaschenpost v2 garlic packet traverses three relays — every relay
 * peels exactly its own layer, rebuilds a fresh 2048-byte packet and forwards it; the last relay
 * deposits the payload into the OH mailbox. Plus the negative paths: dedup, foreign packets,
 * malformed packets.
 */
class GarlicRouterTest {

  private static final OnionSuite SUITE = Protocol23Suites.onion();

  private static final SecureRandom RANDOM = new SecureRandom();

  private ServerContext node1;
  private ServerContext node2;
  private ServerContext node3;
  private InboundCommandProcessor processor1;
  private InboundCommandProcessor processor2;
  private InboundCommandProcessor processor3;
  private OutboundMailboxStore mailbox3;

  private OhId ohId;

  @BeforeEach
  void setUp() {
    node1 = ServerContext.buildDefaultServerContext();
    node1.setOutboundService(new OutboundService(OutboundStore.inMemory()));
    processor1 = new InboundCommandProcessor(node1);

    node2 = ServerContext.buildDefaultServerContext();
    node2.setOutboundService(new OutboundService(OutboundStore.inMemory()));
    processor2 = new InboundCommandProcessor(node2);

    node3 = ServerContext.buildDefaultServerContext();
    OutboundStore store3 = OutboundStore.inMemory();
    OutboundHandleStore handleStore3 = store3.handles();
    mailbox3 = store3.mailbox();
    node3.setOutboundService(new OutboundService(store3));
    processor3 = new InboundCommandProcessor(node3);

    byte[] ohIdBytes = new byte[KademliaId.ID_LENGTH_BYTES];
    RANDOM.nextBytes(ohIdBytes);
    ohId = OhId.fromBytes(ohIdBytes);

    // OH registered on node 3 only
    long now = System.currentTimeMillis();
    handleStore3.put(ohId, new OutboundHandleStore.HandleRecord(new byte[65], now, now + 60_000));
  }

  /** Builds a [4-byte len][payload] frame as expected by {@code parseCommand}. */
  private static ByteBuffer buildFrame(byte[] payload) {
    ByteBuffer buf = ByteBuffer.allocate(4 + payload.length);
    buf.putInt(payload.length);
    buf.put(payload);
    buf.flip();
    return buf;
  }

  /** Adds a connected peer object representing {@code target} to {@code host}'s peer list. */
  private static Peer connect(ServerContext host, ServerContext target, int port) {
    Peer peer = new Peer("127.0.0.1", port, target.getNodeId());
    peer.setConnected(true);
    PeerTestSupport.initWriteBuffer(peer, 65536);
    host.getPeerList().add(peer);
    return peer;
  }

  /** A connected sender peer (the packet origin, e.g. a light client). */
  private static Peer sender(ServerContext host, int port) {
    Peer peer = new Peer("127.0.0.1", port, host.getNodeId());
    peer.setConnected(true);
    PeerTestSupport.initWriteBuffer(peer, 65536);
    host.getPeerList().add(peer);
    return peer;
  }

  /** Reads one FLASCHENPOST_V2 frame from the peer's write buffer. */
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

  /**
   * Builds a layered garlic packet along the given hops: CMD_FORWARD layers for all but the last
   * hop, a CMD_DELIVER layer (to {@code ohId}) for the last hop.
   */
  private byte[] buildLayeredPacket(byte[] payload, ServerContext... hops) throws Exception {
    ServerContext last = hops[hops.length - 1];
    ByteBuffer deliver = ByteBuffer.allocate(1 + KademliaId.ID_LENGTH_BYTES + 4 + payload.length);
    deliver.put(FlaschenpostV2.CMD_DELIVER);
    ohId.writeTo(deliver);
    deliver.putInt(payload.length);
    deliver.put(payload);
    byte[] body =
        FlaschenpostV2.encryptLayer(
            SUITE, last.getNodeId().encryptionPublicKey(), last.getOwnNodeId(), deliver.array());

    for (int i = hops.length - 2; i >= 0; i--) {
      ByteBuffer forward = ByteBuffer.allocate(1 + KademliaId.ID_LENGTH_BYTES + body.length);
      forward.put(FlaschenpostV2.CMD_FORWARD);
      forward.put(hops[i + 1].getOwnNodeId().getBytes());
      forward.put(body);
      body =
          FlaschenpostV2.encryptLayer(
              SUITE,
              hops[i].getNodeId().encryptionPublicKey(),
              hops[i].getOwnNodeId(),
              forward.array());
    }
    return FlaschenpostV2.buildPacket(SUITE, RANDOM.nextInt(), hops[0].getOwnNodeId(), body);
  }

  @Test
  void threeLayerPacket_isPeeledByThreeRelays_andDeliveredToOhMailbox() throws Exception {
    Peer peer1To2 = connect(node1, node2, 9401);
    Peer peer2To3 = connect(node2, node3, 9402);

    byte[] payload = "multi hop garlic message".getBytes(StandardCharsets.UTF_8);
    byte[] packet = buildLayeredPacket(payload, node1, node2, node3);
    int originalPacketId = FlaschenpostV2.parse(SUITE, packet).getPacketId();

    // relay 1 peels its layer and forwards a rebuilt 2048-byte packet to node 2
    processor1.parseCommand(Command.FLASCHENPOST_V2, buildFrame(packet), sender(node1, 9400));
    byte[] toNode2 = readV2Frame(peer1To2);
    assertThat(toNode2).hasSize(FlaschenpostV2.PACKET_SIZE);
    FlaschenpostV2 parsed2 = FlaschenpostV2.parse(SUITE, toNode2);
    assertThat(parsed2.getNextHop()).isEqualTo(node2.getOwnNodeId());
    assertThat(parsed2.getPacketId())
        .as("relays must assign a fresh packet_id")
        .isNotEqualTo(originalPacketId);

    // relay 2 peels its layer and forwards to node 3
    processor2.parseCommand(Command.FLASCHENPOST_V2, buildFrame(toNode2), sender(node2, 9403));
    byte[] toNode3 = readV2Frame(peer2To3);
    assertThat(toNode3).hasSize(FlaschenpostV2.PACKET_SIZE);
    assertThat(FlaschenpostV2.parse(SUITE, toNode3).getNextHop()).isEqualTo(node3.getOwnNodeId());

    // relay 3 peels the CMD_DELIVER layer and deposits into the OH mailbox
    processor3.parseCommand(Command.FLASCHENPOST_V2, buildFrame(toNode3), sender(node3, 9404));
    List<MailItem> items = mailbox3.fetchMessages(ohId, 10, 0);
    assertThat(items).hasSize(1);
    assertThat(items.get(0).getPayload().toByteArray()).isEqualTo(payload);
  }

  @Test
  void duplicatePacketId_isProcessedOnlyOnce() throws Exception {
    Peer peer1To2 = connect(node1, node2, 9411);
    byte[] packet = buildLayeredPacket(new byte[16], node1, node2);

    processor1.parseCommand(Command.FLASCHENPOST_V2, buildFrame(packet), sender(node1, 9410));
    byte[] first = readV2Frame(peer1To2);
    assertThat(first).hasSize(FlaschenpostV2.PACKET_SIZE);

    // the identical packet (same packet_id) again — must be dropped by the dedup cache
    processor1.parseCommand(Command.FLASCHENPOST_V2, buildFrame(packet), sender(node1, 9412));
    PeerTestSupport.writeBuffer(peer1To2).flip();
    assertThat(PeerTestSupport.writeBuffer(peer1To2).hasRemaining())
        .as("a duplicate packet_id must not be forwarded again")
        .isFalse();
  }

  @Test
  void foreignPacket_failsAuthentication_andIsDroppedSilently() throws Exception {
    Peer peer1To2 = connect(node1, node2, 9421);

    // layer encrypted for node 2, but addressed (next_hop) to node 1: node 1 cannot
    // authenticate it and must drop silently — no crash, no forward, no deposit
    byte[] deliver = ByteBuffer.allocate(1 + 20 + 4).put(FlaschenpostV2.CMD_DELIVER).array();
    byte[] body =
        FlaschenpostV2.encryptLayer(
            SUITE, node2.getNodeId().encryptionPublicKey(), node2.getOwnNodeId(), deliver);
    byte[] packet = FlaschenpostV2.buildPacket(SUITE, RANDOM.nextInt(), node1.getOwnNodeId(), body);

    processor1.parseCommand(Command.FLASCHENPOST_V2, buildFrame(packet), sender(node1, 9420));

    PeerTestSupport.writeBuffer(peer1To2).flip();
    assertThat(PeerTestSupport.writeBuffer(peer1To2).hasRemaining()).isFalse();
  }

  @Test
  void packetForAnotherNode_isRoutedUnchangedTowardNextHop() throws Exception {
    Peer peer1To2 = connect(node1, node2, 9431);

    // single-layer packet addressed to node 2 arrives at node 1: pure Kademlia step, the
    // packet must be forwarded byte-identically (no peeling, no rebuild)
    byte[] packet = buildLayeredPacket(new byte[8], node2);

    processor1.parseCommand(Command.FLASCHENPOST_V2, buildFrame(packet), sender(node1, 9430));

    byte[] forwarded = readV2Frame(peer1To2);
    assertThat(forwarded).isEqualTo(packet);
  }

  @Test
  void malformedPacket_isDroppedWithoutCrash() {
    Peer peer1To2 = connect(node1, node2, 9441);

    // wrong size — must be dropped before any processing
    processor1.parseCommand(
        Command.FLASCHENPOST_V2, buildFrame(new byte[100]), sender(node1, 9440));

    PeerTestSupport.writeBuffer(peer1To2).flip();
    assertThat(PeerTestSupport.writeBuffer(peer1To2).hasRemaining()).isFalse();
  }

  @Test
  void deliverForRemoteOh_fallsBackToMs02bForwarding() throws Exception {
    // the final garlic hop (node 1) does not host the OH; it knows the announce record
    // pointing to node 2 and must forward a FlaschenpostPut with the oh_id preserved
    byte[] remoteOhIdBytes = new byte[KademliaId.ID_LENGTH_BYTES];
    RANDOM.nextBytes(remoteOhIdBytes);
    OhId remoteOhId = OhId.fromBytes(remoteOhIdBytes);
    node1
        .getKadStoreManager()
        .put(
            OhDht.buildAnnounceContent(
                remoteOhId, node2.getOwnNodeId(), System.currentTimeMillis()));
    Peer peer1To2 = connect(node1, node2, 9451);

    byte[] payload = "deliver elsewhere".getBytes(StandardCharsets.UTF_8);
    ByteBuffer deliver = ByteBuffer.allocate(1 + KademliaId.ID_LENGTH_BYTES + 4 + payload.length);
    deliver.put(FlaschenpostV2.CMD_DELIVER);
    remoteOhId.writeTo(deliver);
    deliver.putInt(payload.length);
    deliver.put(payload);
    byte[] body =
        FlaschenpostV2.encryptLayer(
            SUITE, node1.getNodeId().encryptionPublicKey(), node1.getOwnNodeId(), deliver.array());
    byte[] packet = FlaschenpostV2.buildPacket(SUITE, RANDOM.nextInt(), node1.getOwnNodeId(), body);

    processor1.parseCommand(Command.FLASCHENPOST_V2, buildFrame(packet), sender(node1, 9450));

    ByteBuffer out = PeerTestSupport.writeBuffer(peer1To2);
    out.flip();
    assertThat(out.hasRemaining()).as("MS02b forward expected").isTrue();
    assertThat(out.get()).isEqualTo(Command.FLASCHENPOST_PUT);
    byte[] forwardedBytes = new byte[out.getInt()];
    out.get(forwardedBytes);
    FlaschenpostPut forwarded = FlaschenpostPut.parseFrom(forwardedBytes);
    assertThat(forwarded.getOhId().toByteArray()).isEqualTo(remoteOhId.toBytes());
    assertThat(forwarded.getContent().toByteArray()).isEqualTo(payload);
  }
}
