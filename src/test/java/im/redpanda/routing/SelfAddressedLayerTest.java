package im.redpanda.routing;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.ByteString;
import im.redpanda.core.Command;
import im.redpanda.core.ServerContext;
import im.redpanda.crypto.suite.OnionSuite;
import im.redpanda.crypto.suite.Protocol23Suites;
import im.redpanda.dht.ChannelDht;
import im.redpanda.dht.KadContent;
import im.redpanda.dht.RecordLookupJob;
import im.redpanda.identity.KademliaId;
import im.redpanda.mailbox.OhId;
import im.redpanda.mailbox.OutboundHandleStore;
import im.redpanda.mailbox.OutboundMailboxStore;
import im.redpanda.mailbox.OutboundService;
import im.redpanda.mailbox.OutboundStore;
import im.redpanda.mailbox.ReturnPath;
import im.redpanda.mailbox.RoutingAckSender;
import im.redpanda.outbound.v1.MailItem;
import im.redpanda.outbound.v1.RoutingAck;
import im.redpanda.proto.FlaschenpostPut;
import im.redpanda.routing.graph.Node;
import im.redpanda.transport.InboundCommandProcessor;
import im.redpanda.transport.Peer;
import im.redpanda.transport.PeerTestSupport;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * A layer addressed to the node itself is delivered locally, like one that arrived from a peer: as
 * the next hop of a {@code CMD_FORWARD} layer and as the first hop of a return path.
 */
class SelfAddressedLayerTest {

  private static final OnionSuite SUITE = Protocol23Suites.onion();

  private static final SecureRandom RANDOM = new SecureRandom();

  private ServerContext node;
  private ServerContext other;
  private InboundCommandProcessor processor;
  private OutboundHandleStore handles;
  private OutboundMailboxStore mailbox;
  private OhId ohId;
  private OhId ackOhId;
  private byte[] ackSessionTag;
  private RecordStoreRateLimiter previousLookupLimiter;
  private RecordStoreRateLimiter previousReflectionLimiter;

  @BeforeEach
  void setUp() {
    node = ServerContext.buildDefaultServerContext();
    OutboundStore store = OutboundStore.inMemory();
    handles = store.handles();
    mailbox = store.mailbox();
    node.setOutboundService(new OutboundService(store, new KademliaId()));
    processor = new InboundCommandProcessor(node);
    other = ServerContext.buildDefaultServerContext();

    ohId = registerOh();
    ackOhId = registerOh();
    ackSessionTag = randomBytes(FlaschenpostV2.SESSION_TAG_LEN);
  }

  @AfterEach
  void tearDown() {
    if (previousLookupLimiter != null) {
      GarlicRouter.swapRecordLookupRateLimiterForTest(previousLookupLimiter);
    }
    if (previousReflectionLimiter != null) {
      ReverseGarlic.swapReflectionRateLimiterForTest(previousReflectionLimiter);
    }
  }

  @Test
  void forwardLayerNamingThisNodeAsNextHopIsDelivered() throws Exception {
    byte[] payload = "two layers for one node".getBytes(StandardCharsets.UTF_8);

    GarlicRouter.handle(node, packet(forwardTo(node, node, deliverBody(node, payload))));

    assertThat(payloads(ohId)).containsExactly(payload);
  }

  @Test
  void fourConsecutiveLayersAreDelivered() throws Exception {
    byte[] payload = {42};

    GarlicRouter.handle(node, packet(forwardedToItself(4, deliverBody(node, payload))));

    assertThat(payloads(ohId)).containsExactly(payload);
  }

  @Test
  void aFifthConsecutiveLayerIsDropped() throws Exception {
    GarlicRouter.handle(node, packet(forwardedToItself(5, deliverBody(node, new byte[] {42}))));

    assertThat(payloads(ohId)).isEmpty();
  }

  @Test
  void aForeignNextHopAfterFourOwnLayersIsSentOn() throws Exception {
    Peer toOther = connect(other, 9704);
    byte[] last = forwardTo(node, other, deliverBody(other, new byte[] {42}));

    GarlicRouter.handle(node, packet(forwardedToItself(4, last)));

    assertSentTo(toOther, other);
  }

  @Test
  void aReturnPathOfFourOwnHopsArrives() throws Exception {
    KademliaId key = storeRecord();

    GarlicRouter.handle(node, packet(body(node, lookup(key, returnPath(node, node, node, node)))));

    assertThat(payloads(ackOhId)).hasSize(1);
  }

  @Test
  void theReturnPathCountsItsLayersAfresh() throws Exception {
    KademliaId key = storeRecord();
    byte[] request = body(node, lookup(key, returnPath(node, node, node, node)));

    GarlicRouter.handle(node, packet(forwardedToItself(4, request)));

    assertThat(payloads(ackOhId)).hasSize(1);
  }

  @Test
  void anOwnLayerStaysLocalAlthoughTheGraphRoutesToThisNodeViaAPeer() throws Exception {
    Peer toOther = connect(other, 9703);
    PeerTestSupport.setAuthed(toOther, true);
    Node self = new Node(node, node.getNodeId());
    Node neighbour = new Node(node, other.getNodeId());
    node.setNode(self);
    toOther.setNode(neighbour);
    node.getNodeStore().put(node.getOwnNodeId(), self);
    var graph = node.getNodeStore().getNodeGraph();
    graph.addVertex(self);
    graph.addVertex(neighbour);
    graph.setEdgeWeight(graph.addEdge(self, neighbour), 1.0);
    graph.setEdgeWeight(graph.addEdge(neighbour, self), 1.0);
    assertThat(OhForwarder.selectNextPeer(node, node.getOwnNodeId())).isSameAs(toOther);
    byte[] payload = "stays here".getBytes(StandardCharsets.UTF_8);

    GarlicRouter.handle(node, packet(forwardTo(node, node, deliverBody(node, payload))));

    assertThat(payloads(ohId)).containsExactly(payload);
    assertThat(PeerTestSupport.writeBuffer(toOther).position()).isZero();
  }

  @Test
  void theReflectionLimitAppliesToAnOwnFirstReturnHop() throws Exception {
    KademliaId key = storeRecord();
    previousReflectionLimiter =
        ReverseGarlic.swapReflectionRateLimiterForTest(
            new RecordStoreRateLimiter(1, 60_000L, System.currentTimeMillis()));

    for (int i = 0; i < 2; i++) {
      GarlicRouter.handle(node, packet(body(node, lookup(key, returnPath(node)))));
    }

    assertThat(payloads(ackOhId)).hasSize(1);
  }

  @Test
  void recordLookupAnswerWithThisNodeAsFirstReturnHopArrives() throws Exception {
    KademliaId key = storeRecord();

    GarlicRouter.handle(node, packet(body(node, lookup(key, returnPath(node)))));

    assertThat(payloads(ackOhId))
        .singleElement()
        .satisfies(answer -> assertThat(answer[0]).isEqualTo(RecordLookupJob.RESPONSE_FOUND));
  }

  @Test
  void recordLookupAnswerContinuesToTheSecondReturnHop() throws Exception {
    KademliaId key = storeRecord();
    Peer toOther = connect(other, 9701);

    GarlicRouter.handle(node, packet(body(node, lookup(key, returnPath(node, other)))));

    assertSentTo(toOther, other);
  }

  @Test
  void rAckOfAnAckedDeliverWithThisNodeAsFirstReturnHopArrives() throws Exception {
    byte[] payload = "acked".getBytes(StandardCharsets.UTF_8);
    byte[] path = returnPath(node).serialize();
    ByteBuffer deliver =
        ByteBuffer.allocate(1 + 20 + 1 + path.length + 4 + payload.length)
            .put(FlaschenpostV2.CMD_DELIVER_ACKED)
            .put(ohId.toBytes())
            .put((byte) 0)
            .put(path)
            .putInt(payload.length)
            .put(payload);

    GarlicRouter.handle(node, packet(body(node, deliver.array())));

    assertThat(payloads(ohId)).containsExactly(payload);
    assertStoredAck();
  }

  @Test
  void rAckOfAForwardedPutWithThisNodeAsFirstReturnHopArrives() throws Exception {
    byte[] put =
        FlaschenpostPut.newBuilder()
            .setOhId(ByteString.copyFrom(ohId.toBytes()))
            .setContent(ByteString.copyFromUtf8("put"))
            .setReturnPath(ByteString.copyFrom(returnPath(node).serialize()))
            .build()
            .toByteArray();
    Peer sender = connect(ServerContext.buildDefaultServerContext(), 9702);
    ByteBuffer frame = ByteBuffer.allocate(4 + put.length).putInt(put.length).put(put).flip();

    processor.parseCommand(Command.FLASCHENPOST_PUT, frame, sender);

    assertStoredAck();
  }

  @Test
  void theSameInnerLayerIsProcessedOnlyOnce() throws Exception {
    byte[] inner = deliverBody(node, new byte[] {1});

    GarlicRouter.handle(node, packet(forwardTo(node, node, inner)));
    GarlicRouter.handle(node, packet(forwardTo(node, node, inner)));

    assertThat(payloads(ohId)).hasSize(1);
  }

  @Test
  void theRecordLookupLimitAppliesToASelfForwardedLayer() throws Exception {
    KademliaId key = storeRecord();
    previousLookupLimiter =
        GarlicRouter.swapRecordLookupRateLimiterForTest(
            new RecordStoreRateLimiter(1, 60_000L, System.currentTimeMillis()));

    for (int i = 0; i < 2; i++) {
      byte[] inner = body(node, lookup(key, returnPath(node)));
      GarlicRouter.handle(node, packet(forwardTo(node, node, inner)));
    }

    assertThat(payloads(ackOhId)).hasSize(1);
  }

  @Test
  void aTamperedInnerLayerIsDropped() throws Exception {
    byte[] inner = deliverBody(node, new byte[] {1});
    inner[inner.length - 1] ^= 1;

    GarlicRouter.handle(node, packet(forwardTo(node, node, inner)));

    assertThat(payloads(ohId)).isEmpty();
  }

  private static void assertSentTo(Peer peer, ServerContext nextHop) {
    ByteBuffer out = PeerTestSupport.writeBuffer(peer);
    out.flip();
    assertThat(out.hasRemaining()).isTrue();
    assertThat(out.get()).isEqualTo(Command.FLASCHENPOST_V2);
    byte[] forwarded = new byte[out.getInt()];
    out.get(forwarded);
    assertThat(FlaschenpostV2.parse(SUITE, forwarded).getNextHop())
        .isEqualTo(nextHop.getOwnNodeId());
  }

  private void assertStoredAck() throws Exception {
    List<byte[]> acks = payloads(ackOhId);
    assertThat(acks).hasSize(1);
    assertThat(RoutingAck.parseFrom(acks.get(0)).getStatus())
        .isEqualTo(RoutingAckSender.STATUS_STORED);
  }

  private static byte[] randomBytes(int len) {
    byte[] bytes = new byte[len];
    RANDOM.nextBytes(bytes);
    return bytes;
  }

  private OhId registerOh() {
    OhId id = OhId.fromBytes(randomBytes(KademliaId.ID_LENGTH_BYTES));
    long now = System.currentTimeMillis();
    handles.put(id, new OutboundHandleStore.HandleRecord(new byte[65], now, now + 60_000));
    return id;
  }

  private Peer connect(ServerContext target, int port) {
    Peer peer = new Peer("127.0.0.1", port, target.getNodeId());
    peer.setConnected(true);
    PeerTestSupport.initWriteBuffer(peer, 65536);
    node.getPeerList().add(peer);
    return peer;
  }

  private List<byte[]> payloads(OhId id) {
    return mailbox.fetchMessages(id, 10, 0).stream()
        .map(MailItem::getPayload)
        .map(ByteString::toByteArray)
        .toList();
  }

  private static byte[] body(ServerContext hop, byte[] plaintext) throws GeneralSecurityException {
    return FlaschenpostV2.encryptLayer(
        SUITE, hop.getNodeId().encryptionPublicKey(), hop.getOwnNodeId(), plaintext);
  }

  private byte[] deliverBody(ServerContext hop, byte[] payload) throws GeneralSecurityException {
    return body(
        hop,
        ByteBuffer.allocate(1 + 20 + 4 + payload.length)
            .put(FlaschenpostV2.CMD_DELIVER)
            .put(ohId.toBytes())
            .putInt(payload.length)
            .put(payload)
            .array());
  }

  /** A CMD_FORWARD layer for {@code hop} that carries {@code inner} on to {@code next}. */
  private static byte[] forwardTo(ServerContext hop, ServerContext next, byte[] inner)
      throws GeneralSecurityException {
    return body(
        hop,
        ByteBuffer.allocate(1 + 20 + inner.length)
            .put(FlaschenpostV2.CMD_FORWARD)
            .put(next.getOwnNodeId().getBytes())
            .put(inner)
            .array());
  }

  /** Wraps {@code innermost} in forward layers until the packet holds {@code layers} of them. */
  private byte[] forwardedToItself(int layers, byte[] innermost) throws GeneralSecurityException {
    byte[] body = innermost;
    for (int i = 1; i < layers; i++) {
      body = forwardTo(node, node, body);
    }
    return body;
  }

  private byte[] packet(byte[] body) {
    return FlaschenpostV2.buildPacket(SUITE, RANDOM.nextInt(), node.getOwnNodeId(), body);
  }

  private ReturnPath returnPath(ServerContext... hops) {
    return new ReturnPath(
        ackOhId,
        ackSessionTag,
        List.of(hops).stream()
            .map(
                hop ->
                    new ReturnPath.Hop(
                        hop.getOwnNodeId(), hop.getNodeId().getEncryptionPublicKeyBytes()))
            .toList());
  }

  private KademliaId storeRecord() {
    byte[] secret = randomBytes(32);
    long now = System.currentTimeMillis();
    KadContent record =
        ChannelDht.buildRecordContent(secret, randomBytes(ChannelDht.RECORD_SIZE_BYTES), now);
    assertThat(node.getKadStoreManager().put(record)).isTrue();
    return ChannelDht.rendezvousKademliaId(secret, now);
  }

  private static byte[] lookup(KademliaId key, ReturnPath returnPath) {
    byte[] path = returnPath.serialize();
    return ByteBuffer.allocate(1 + 20 + path.length)
        .put(FlaschenpostV2.CMD_RECORD_LOOKUP)
        .put(key.getBytes())
        .put(path)
        .array();
  }
}
