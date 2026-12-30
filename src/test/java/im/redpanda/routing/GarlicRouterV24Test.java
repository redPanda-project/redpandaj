package im.redpanda.routing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

import com.google.protobuf.ByteString;
import im.redpanda.core.Command;
import im.redpanda.core.ServerContext;
import im.redpanda.core.TestNodePolicies;
import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.Layer;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.SuiteId;
import im.redpanda.crypto.identity.IdentityState;
import im.redpanda.crypto.identity.IdentityStore;
import im.redpanda.crypto.identity.OwnIdentity;
import im.redpanda.crypto.identity.UnixClock;
import im.redpanda.crypto.policy.MemoryPolicyStore;
import im.redpanda.crypto.policy.PolicyService;
import im.redpanda.crypto.policy.SuiteState;
import im.redpanda.crypto.policy.TestPolicies;
import im.redpanda.crypto.policy.TestRoots;
import im.redpanda.crypto.suite.DhtRecordLimits;
import im.redpanda.crypto.suite.OnionSuite;
import im.redpanda.crypto.suite.Protocol23Suites;
import im.redpanda.crypto.suite.TestSuites;
import im.redpanda.dht.ChannelDht;
import im.redpanda.dht.DhtRecordV24;
import im.redpanda.dht.TestRecords;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.NodeId;
import im.redpanda.mailbox.OhId;
import im.redpanda.mailbox.OutboundHandleStore;
import im.redpanda.mailbox.OutboundMailboxStore;
import im.redpanda.mailbox.OutboundService;
import im.redpanda.mailbox.OutboundStore;
import im.redpanda.mailbox.ReturnPath;
import im.redpanda.mailbox.ReturnPathV24;
import im.redpanda.mailbox.RoutingAckSender;
import im.redpanda.outbound.v1.MailItem;
import im.redpanda.outbound.v1.RoutingAck;
import im.redpanda.proto.DhtRecord;
import im.redpanda.proto.FlaschenpostPut;
import im.redpanda.proto.KademliaStore;
import im.redpanda.transport.InboundCommandProcessor;
import im.redpanda.transport.Peer;
import im.redpanda.transport.PeerTestSupport;
import java.nio.ByteBuffer;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** The garlic router on protocol 24. */
class GarlicRouterV24Test {

  private static final SecureRandom RANDOM = new SecureRandom();
  private static final long DAY = 86_400;
  private static final OnionSuite O_C1 = suite(TestPolicies.O_C1);
  private static final OnionSuite O_C2 = suite(TestPolicies.O_C2);

  /** Shared, as signing an identity anchor takes long. */
  private static OwnIdentity identity;

  private ServerContext node;
  private Peer toOther;
  private OutboundHandleStore handles;
  private OutboundMailboxStore mailbox;
  private OhId ohId;
  private OhId ackOhId;
  private RecordStoreRateLimiter previousLookupLimiter;

  @BeforeAll
  static void createIdentity() throws Exception {
    identity = identity(() -> System.currentTimeMillis() / 1000);
    identity.refresh();
  }

  @BeforeEach
  void setUp() {
    node = node(identity, SuiteState.ACTIVE);
    OutboundStore store = OutboundStore.inMemory();
    handles = store.handles();
    mailbox = store.mailbox();
    node.setOutboundService(new OutboundService(store, new KademliaId()));
    NodeId other = NodeId.generateWithSimpleKey();
    toOther = new Peer("127.0.0.1", 9801, other);
    toOther.setConnected(true);
    PeerTestSupport.initWriteBuffer(toOther, 65536);
    node.getPeerList().add(toOther);
    ohId = registerOh();
    ackOhId = registerOh();
  }

  @AfterEach
  void tearDown() {
    if (previousLookupLimiter != null) {
      GarlicRouter.swapRecordLookupRateLimiterForTest(previousLookupLimiter);
    }
  }

  @Test
  void aLayerOfEitherSuiteIsOpenedAlsoOfTheOneNotPreferred() throws Exception {
    for (OnionSuite suite : List.of(O_C1, O_C2)) {
      GarlicRouter.handle(node, packet(suite, self(), deliver(suite, identity)));
    }

    assertThat(payloads(ohId)).hasSize(2);
  }

  @Test
  void aForeignPacketIsSentOnUnchanged() throws Exception {
    OnionSuite fake = suite(SuiteId.of(0xFF01));
    byte[] packet = packet(fake, otherId(), new byte[OnionPacketV24.bodyHeaderLength(fake) + 40]);
    // a ciphertext length the parser takes
    ByteBuffer.wrap(packet).putInt(OnionPacketV24.headerLength(fake) - 4, 40);

    GarlicRouter.handle(node, packet);

    assertThat(sent()).containsExactly(packet);
  }

  @Test
  void theSameForeignPacketIsSentOnOnce() throws Exception {
    byte[] packet = packet(O_C1, otherId(), deliver(O_C1, identity));

    GarlicRouter.handle(node, packet);
    GarlicRouter.handle(node, packet);

    assertThat(sent()).containsExactly(packet);
  }

  @Test
  void aRefusedSuiteDoesNotUseUpThePacketId() throws Exception {
    ServerContext strict = node(identity, SuiteState.FORBIDDEN);
    strict.getPeerList().add(toOther);
    int packetId = RANDOM.nextInt();
    byte[] refused = OnionPacketV24.buildPacket(O_C2, packetId, otherId(), deliver(O_C2, identity));
    byte[] accepted =
        OnionPacketV24.buildPacket(O_C1, packetId, otherId(), deliver(O_C1, identity));

    GarlicRouter.handle(strict, refused);
    GarlicRouter.handle(strict, accepted);

    assertThat(sent()).containsExactly(accepted);
  }

  @Test
  void aRouterThatIsNotFullyWiredDrops() throws Exception {
    byte[] body = deliver(O_C1, identity);
    List<java.util.function.Consumer<ServerContext>> missing =
        List.of(
            context -> context.setNodePolicy(null),
            context -> context.setSuiteRegistry(null),
            context -> context.setOwnIdentity(null));
    for (var removal : missing) {
      ServerContext bare = node(identity, SuiteState.ACTIVE);
      bare.setOutboundService(node.getOutboundService());
      // taken first: the id of a node comes from its identity
      KademliaId own = bare.getOwnNodeId();
      removal.accept(bare);
      byte[] packet = packet(O_C1, own, body);

      assertThatCode(() -> GarlicRouter.handle(bare, packet)).doesNotThrowAnyException();
    }

    assertThat(payloads(ohId)).isEmpty();
  }

  @Test
  void theRelayKeepsTheSuiteOfThePacket() throws Exception {
    for (OnionSuite suite : List.of(O_C1, O_C2)) {
      byte[] inner = deliver(suite, identity);

      GarlicRouter.handle(node, packet(suite, self(), forward(suite, otherId(), inner)));

      assertThat(sent())
          .singleElement()
          .satisfies(
              rebuilt -> {
                OnionPacketV24 parsed = parse(rebuilt);
                assertThat(parsed.getSuite()).isSameAs(suite);
                assertThat(parsed.getNextHop()).isEqualTo(otherId());
              });
    }
  }

  @Test
  void aForbiddenSuiteIsNeitherOpenedNorSentOn() throws Exception {
    ServerContext strict = node(identity, SuiteState.FORBIDDEN);
    strict.setOutboundService(node.getOutboundService());
    strict.getPeerList().add(toOther);

    GarlicRouter.handle(strict, packet(O_C2, self(), deliver(O_C2, identity)));
    GarlicRouter.handle(strict, packet(O_C2, otherId(), deliver(O_C2, identity)));

    assertThat(payloads(ohId)).isEmpty();
    assertThat(sent()).isEmpty();
  }

  @Test
  void anUnknownSuiteIsNotSentOn() throws Exception {
    byte[] packet = packet(O_C1, otherId(), deliver(O_C1, identity));
    ByteBuffer.wrap(packet).putShort(1, (short) 0x02FE);

    GarlicRouter.handle(node, packet);

    assertThat(sent()).isEmpty();
  }

  @Test
  void eachProtocolTakesItsOwnPacketsOnly() throws Exception {
    OnionSuite old = Protocol23Suites.onion();
    byte[] body =
        FlaschenpostV2.encryptLayer(
            old, node.getNodeId().encryptionPublicKey(), otherId(), new byte[] {1});
    GarlicRouter.handle(node, FlaschenpostV2.buildPacket(old, RANDOM.nextInt(), otherId(), body));
    assertThat(sent()).isEmpty();

    ServerContext protocol23 = node(identity, SuiteState.ACTIVE);
    protocol23.setProtocol24(false);
    protocol23.getPeerList().add(toOther);
    GarlicRouter.handle(protocol23, packet(O_C1, otherId(), deliver(O_C1, identity)));
    assertThat(sent()).isEmpty();
  }

  @Test
  void aReplacedHopKeyOpensOnlyWhileItIsKept() throws Exception {
    long start = System.currentTimeMillis() / 1000;
    AtomicLong now = new AtomicLong(start);
    OwnIdentity rotating = identity(now::get);
    rotating.refresh();
    ServerContext relay = node(rotating, SuiteState.ACTIVE);
    relay.setOutboundService(node.getOutboundService());
    KademliaId own = relay.getOwnNodeId();
    byte[] kept = deliver(O_C1, rotating);
    byte[] expired = deliver(O_C1, rotating);
    now.set(start + 15 * DAY);
    rotating.refresh();

    GarlicRouter.handle(relay, packet(O_C1, own, kept));
    assertThat(payloads(ohId)).hasSize(1);

    now.set(start + 32 * DAY);
    GarlicRouter.handle(relay, packet(O_C1, own, expired));
    assertThat(payloads(ohId)).hasSize(1);
  }

  @Test
  void nineKeysAreTriedAtMost() throws Exception {
    KeyPair hop = O_C1.keyAgreement().generateKeyPair();
    byte[] body = OnionPacketV24.encryptLayer(O_C1, hop.publicKey(), self(), new byte[] {1});
    OnionPacketV24 onion = parse(packet(O_C1, self(), body));
    List<PrivateKey> keys = new ArrayList<>();
    for (int i = 0; i < 8; i++) {
      keys.add(O_C1.keyAgreement().generateKeyPair().privateKey());
    }
    keys.add(hop.privateKey());
    assertThat(GarlicRouter.openWithAny(onion, keys)).containsExactly(1);

    keys.add(0, O_C1.keyAgreement().generateKeyPair().privateKey());
    assertThat(GarlicRouter.openWithAny(onion, keys)).isNull();
  }

  @Test
  void aLayerIsProcessedOnceUnderAnyPacketId() throws Exception {
    byte[] body = deliver(O_C1, identity);

    GarlicRouter.handle(node, packet(O_C1, self(), body));
    GarlicRouter.handle(node, packet(O_C1, self(), body));

    assertThat(payloads(ohId)).hasSize(1);
  }

  @Test
  void aLayerThatFailsToOpenIsNotMarkedAsSeen() throws Exception {
    byte[] body = deliver(O_C1, identity);
    byte[] tampered = body.clone();
    tampered[tampered.length - 1] ^= 1;

    GarlicRouter.handle(node, packet(O_C1, self(), tampered));
    GarlicRouter.handle(node, packet(O_C1, self(), body));

    assertThat(payloads(ohId)).hasSize(1);
  }

  @Test
  void fourOwnLayersArePeeledInARowAndNoFifth() throws Exception {
    for (int layers : new int[] {5, 4}) {
      byte[] body = deliver(O_C1, identity);
      for (int i = 1; i < layers; i++) {
        body = forward(O_C1, self(), body);
      }
      GarlicRouter.handle(node, packet(O_C1, self(), body));

      assertThat(payloads(ohId)).hasSize(layers == 4 ? 1 : 0);
    }
  }

  @Test
  void theCellSizeBoundsTheLayersOfAPacket() throws Exception {
    for (SuiteId id : TestSuites.registry().shipped(Layer.ONION)) {
      OnionSuite suite = suite(id);
      KeyPair hop = suite.keyAgreement().generateKeyPair();
      byte[] body = OnionPacketV24.encryptLayer(suite, hop.publicKey(), self(), new byte[1]);
      int layers = 0;
      while (fits(suite, body)) {
        layers++;
        byte[] plaintext = new byte[1 + KademliaId.ID_LENGTH_BYTES + body.length];
        body = OnionPacketV24.encryptLayer(suite, hop.publicKey(), self(), plaintext);
      }

      assertThat(layers).as(suite.name()).isEqualTo(suite.cellSize() == 2048 ? 24 : 11);
    }
  }

  @Test
  void anAckedDeliveryIsAckedAlongTheNewPath() throws Exception {
    // the single hop is this node, so the ack onion comes back to the protocol 24 router
    GarlicRouter.handle(node, packet(O_C1, self(), acked(path(O_C2, 3600, 1))));

    assertThat(payloads(ohId)).hasSize(1);
    assertStoredAck();
  }

  @Test
  void anExpiredPathStoresTheMessageWithoutAnAck() throws Exception {
    GarlicRouter.handle(node, packet(O_C1, self(), acked(path(O_C1, -1, 0))));
    put(path(O_C1, -1, 0).serialize());

    assertThat(payloads(ohId)).hasSize(2);
    assertThat(payloads(ackOhId)).isEmpty();
  }

  @Test
  void aForwardedPutIsAckedAlongTheNewPath() throws Exception {
    put(path(O_C1, 3600, 0).serialize());

    assertStoredAck();
  }

  @Test
  void aPutTakesTheLongestPathOfProtocol24() throws Exception {
    ReturnPathV24 longest = path(O_C1, 3600, ReturnPath.MAX_HOPS);
    assertThat(longest.serialize().length).isGreaterThan(ReturnPath.MAX_SERIALIZED_LEN);

    put(longest.serialize());

    assertThat(payloads(ohId)).hasSize(1);
  }

  @Test
  void aPathOfProtocol23IsNotReadOnProtocol24() throws Exception {
    byte[] old = new ReturnPath(ackOhId, new byte[16], List.of()).serialize();

    put(old);
    GarlicRouter.handle(node, packet(O_C1, self(), acked(old)));

    assertThat(payloads(ohId)).isEmpty();
  }

  @Test
  void theForwarderAcksOnlyAlongAPathThatIsUsableWhenThePutIsTaken() throws Exception {
    assertThat(OhForwarder.ackPathOf(node, path(O_C1, 3600, 0).serialize())).isNotNull();
    assertThat(OhForwarder.ackPathOf(node, path(O_C1, -1, 0).serialize())).isNull();
    assertThat(OhForwarder.ackPathOf(node, path(O_C1, 2 * DAY, 0).serialize())).isNull();
  }

  @Test
  void aLookupWithAnUnusablePathTakesNoToken() throws Exception {
    previousLookupLimiter =
        GarlicRouter.swapRecordLookupRateLimiterForTest(
            new RecordStoreRateLimiter(1, 60_000L, System.currentTimeMillis()));
    byte[] secret = new byte[32];
    RANDOM.nextBytes(secret);
    long now = System.currentTimeMillis();
    DhtRecordV24 record = channelRecord(secret, now);
    assertThat(node.getKadStoreManager().put(record)).isTrue();

    for (long ttl : new long[] {-1, 2 * DAY, 3600}) {
      byte[] path = path(O_C1, ttl, 0).serialize();
      byte[] lookup =
          ByteBuffer.allocate(1 + 20 + 32 + path.length)
              .put(FlaschenpostV2.CMD_RECORD_LOOKUP)
              .put(record.getId().getBytes())
              .put(record.signerId())
              .put(path)
              .array();
      GarlicRouter.handle(node, packet(O_C1, self(), body(O_C1, identity, lookup)));
    }

    assertThat(payloads(ackOhId)).hasSize(1);
  }

  @Test
  void aChannelRecordIsStored() throws Exception {
    DhtRecordV24 record = channelRecord(TestRecords.secret(), System.currentTimeMillis());

    store(record.toProto());

    assertThat(node.getKadStoreManager().get(record.getId(), record.signerId())).isNotNull();
  }

  @Test
  void aStoreTakesAChannelRecordOnly() throws Exception {
    long now = System.currentTimeMillis();
    DhtRecordV24 mailboxRecord =
        DhtRecordV24.create(
            TestSuites.registry(),
            DhtRecordV24.KIND_MAILBOX,
            TestRecords.secret(),
            new byte[DhtRecordLimits.STANDARD.mailboxRecordBytes()],
            now);
    DhtRecordV24 expired =
        channelRecord(TestRecords.secret(), now - ChannelDht.MAX_RECORD_AGE_MS - 60_000);
    DhtRecordV24 ahead =
        channelRecord(TestRecords.secret(), now + ChannelDht.MAX_FUTURE_SKEW_MS + 60_000);
    DhtRecordV24 forged = channelRecord(TestRecords.secret(), now);
    byte[] changed = forged.getContent();
    changed[0] ^= 1;
    DhtRecord otherContent =
        forged.toProto().toBuilder().setContent(ByteString.copyFrom(changed)).build();

    for (DhtRecordV24 refused : List.of(mailboxRecord, expired, ahead)) {
      store(refused.toProto());
      assertThat(node.getKadStoreManager().get(refused.getId(), refused.signerId())).isNull();
    }
    store(otherContent);
    assertThat(node.getKadStoreManager().get(forged.getId(), forged.signerId())).isNull();
  }

  private void store(DhtRecord record) throws GeneralSecurityException {
    byte[] message = KademliaStore.newBuilder().setRecord(record).build().toByteArray();
    byte[] layer =
        ByteBuffer.allocate(1 + 4 + message.length)
            .put(FlaschenpostV2.CMD_RECORD_STORE)
            .putInt(message.length)
            .put(message)
            .array();
    GarlicRouter.handle(node, packet(O_C1, self(), body(O_C1, identity, layer)));
  }

  private static DhtRecordV24 channelRecord(byte[] secret, long timestampMs) {
    return DhtRecordV24.create(
        TestSuites.registry(),
        DhtRecordV24.KIND_CHANNEL,
        secret,
        new byte[DhtRecordLimits.STANDARD.channelRecordBytes()],
        timestampMs);
  }

  private static OnionSuite suite(SuiteId id) {
    return TestSuites.registry().onion(id).orElseThrow();
  }

  private static OwnIdentity identity(UnixClock clock) {
    return OwnIdentity.forNode(
        clock,
        new IdentityStore() {
          private IdentityState state;

          @Override
          public java.util.Optional<IdentityState> load() {
            return java.util.Optional.ofNullable(state);
          }

          @Override
          public void save(IdentityState next) {
            state = next;
          }
        },
        null);
  }

  /** A node on protocol 24 that prefers O-C1. */
  private static ServerContext node(OwnIdentity identity, SuiteState ofOc2) {
    TestPolicies policies = new TestPolicies(TestRoots.TESTNET);
    ServerContext context = ServerContext.buildDefaultServerContext();
    context.setProtocol24(true);
    context.setSuiteRegistry(TestSuites.registry());
    context.setOwnIdentity(identity);
    context.setNodePolicy(
        TestNodePolicies.of(
            new PolicyService(
                TestSuites.registry(),
                policies.trusted(
                    1,
                    policies.signed(
                        1,
                        List.of(
                            TestPolicies.rule(TestPolicies.L_H1, SuiteState.PREFERRED),
                            TestPolicies.rule(TestPolicies.O_C1, SuiteState.PREFERRED),
                            TestPolicies.rule(TestPolicies.O_C2, ofOc2),
                            TestPolicies.rule(SuiteId.of(0xFF01), SuiteState.ACTIVE),
                            TestPolicies.rule(TestPolicies.E_C1, SuiteState.PREFERRED)))),
                new MemoryPolicyStore())));
    return context;
  }

  private KademliaId self() {
    return node.getOwnNodeId();
  }

  private KademliaId otherId() {
    return toOther.getKademliaId();
  }

  private static byte[] packet(OnionSuite suite, KademliaId nextHop, byte[] body) {
    return OnionPacketV24.buildPacket(suite, RANDOM.nextInt(), nextHop, body);
  }

  private static OnionPacketV24 parse(byte[] packet) {
    return ((OnionPacketV24.Readable) OnionPacketV24.parse(TestSuites.registry(), packet)).packet();
  }

  private static boolean fits(OnionSuite suite, byte[] body) {
    try {
      packet(suite, new KademliaId(), body);
      return true;
    } catch (IllegalArgumentException e) {
      return false;
    }
  }

  /** A layer body for the holder of the identity, sealed to its current hop key. */
  private static byte[] body(OnionSuite suite, OwnIdentity hop, byte[] plaintext)
      throws GeneralSecurityException {
    var speaker = hop.speaker().orElseThrow();
    KademliaId hopId = KademliaId.fromFingerprint(speaker.fingerprint());
    return OnionPacketV24.encryptLayer(
        suite, speaker.bundle().content().kemKeys().get(0), hopId, plaintext);
  }

  private byte[] deliver(OnionSuite suite, OwnIdentity hop) throws GeneralSecurityException {
    return body(
        suite,
        hop,
        ByteBuffer.allocate(1 + 20 + 4 + 1)
            .put(FlaschenpostV2.CMD_DELIVER)
            .put(ohId.toBytes())
            .putInt(1)
            .put((byte) 7)
            .array());
  }

  private byte[] forward(OnionSuite suite, KademliaId next, byte[] inner)
      throws GeneralSecurityException {
    return body(
        suite,
        identity,
        ByteBuffer.allocate(1 + 20 + inner.length)
            .put(FlaschenpostV2.CMD_FORWARD)
            .put(next.getBytes())
            .put(inner)
            .array());
  }

  private byte[] acked(ReturnPathV24 path) throws GeneralSecurityException {
    return acked(path.serialize());
  }

  private byte[] acked(byte[] path) throws GeneralSecurityException {
    return body(
        O_C1,
        identity,
        ByteBuffer.allocate(1 + 20 + 1 + path.length + 4 + 1)
            .put(FlaschenpostV2.CMD_DELIVER_ACKED)
            .put(ohId.toBytes())
            .put((byte) 0)
            .put(path)
            .putInt(1)
            .put((byte) 7)
            .array());
  }

  /** A return path over {@code hops} times this node, expiring {@code ttl} seconds from now. */
  private ReturnPathV24 path(OnionSuite suite, long ttl, int hops) {
    var speaker = identity.speaker().orElseThrow();
    byte[] key = speaker.bundle().content().kemKeys().get(0).bytes();
    List<ReturnPath.Hop> list = new ArrayList<>();
    for (int i = 0; i < hops; i++) {
      list.add(new ReturnPath.Hop(self(), key));
    }
    return new ReturnPathV24(
        suite, System.currentTimeMillis() / 1000 + ttl, ackOhId, new byte[16], list);
  }

  private void put(byte[] returnPath) {
    byte[] put =
        FlaschenpostPut.newBuilder()
            .setOhId(ByteString.copyFrom(ohId.toBytes()))
            .setContent(ByteString.copyFromUtf8("put"))
            .setReturnPath(ByteString.copyFrom(returnPath))
            .build()
            .toByteArray();
    ByteBuffer frame = ByteBuffer.allocate(4 + put.length).putInt(put.length).put(put).flip();
    Peer sender = new Peer("127.0.0.1", 9802, NodeId.generateWithSimpleKey());
    sender.setConnected(true);
    PeerTestSupport.initWriteBuffer(sender, 65536);
    new InboundCommandProcessor(node).parseCommand(Command.FLASCHENPOST_PUT, frame, sender);
  }

  private void assertStoredAck() throws Exception {
    List<byte[]> acks = payloads(ackOhId);
    assertThat(acks).hasSize(1);
    assertThat(RoutingAck.parseFrom(acks.get(0)).getStatus())
        .isEqualTo(RoutingAckSender.STATUS_STORED);
  }

  private OhId registerOh() {
    byte[] bytes = new byte[KademliaId.ID_LENGTH_BYTES];
    RANDOM.nextBytes(bytes);
    OhId id = OhId.fromBytes(bytes);
    long now = System.currentTimeMillis();
    handles.put(id, new OutboundHandleStore.HandleRecord(new byte[65], now, now + 60_000));
    return id;
  }

  private List<byte[]> payloads(OhId id) {
    return mailbox.fetchMessages(id, 10, 0).stream()
        .map(MailItem::getPayload)
        .map(ByteString::toByteArray)
        .toList();
  }

  /** Drains the packets the node wrote toward the other one. */
  private List<byte[]> sent() {
    ByteBuffer out = PeerTestSupport.writeBuffer(toOther);
    out.flip();
    List<byte[]> packets = new ArrayList<>();
    while (out.hasRemaining()) {
      assertThat(out.get()).isEqualTo(Command.FLASCHENPOST_V2);
      byte[] packet = new byte[out.getInt()];
      out.get(packet);
      packets.add(packet);
    }
    out.clear();
    return packets;
  }
}
