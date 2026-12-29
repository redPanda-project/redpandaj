package im.redpanda.routing;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.ByteString;
import im.redpanda.core.Command;
import im.redpanda.core.ServerContext;
import im.redpanda.core.TestNodePolicies;
import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.SuiteId;
import im.redpanda.crypto.identity.BundleException;
import im.redpanda.crypto.identity.Fingerprint;
import im.redpanda.crypto.identity.IdentityState;
import im.redpanda.crypto.identity.IdentityStore;
import im.redpanda.crypto.identity.OwnBundlePolicy;
import im.redpanda.crypto.identity.OwnIdentity;
import im.redpanda.crypto.identity.VerifiedBundle;
import im.redpanda.crypto.policy.MemoryPolicyStore;
import im.redpanda.crypto.policy.PolicyService;
import im.redpanda.crypto.policy.SuiteState;
import im.redpanda.crypto.policy.TestPolicies;
import im.redpanda.crypto.policy.TestRoots;
import im.redpanda.crypto.suite.DhtRecordLimits;
import im.redpanda.crypto.suite.OnionSuite;
import im.redpanda.crypto.suite.TestSuites;
import im.redpanda.dht.DhtRecordV24;
import im.redpanda.dht.RecordLookupJob;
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
import im.redpanda.proto.KademliaStore;
import im.redpanda.transport.Peer;
import im.redpanda.transport.PeerTestSupport;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.RecordComponent;
import java.nio.ByteBuffer;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.locks.Lock;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Onion round trips of protocol 24 over several nodes of one JVM. No sockets: what a node writes
 * toward a peer is handed to the router of that node.
 *
 * <p>The sender {@code S} reaches the final node {@code C} over {@code A} and {@code B}; answers
 * come back over {@code B} and {@code A}.
 *
 * <p>An {@link OwnIdentity} holds no hop key of the test suite's key agreement (its private key is
 * not its seed), so the test adds one to each identity, and for that suite builds the selection
 * itself instead of taking it from the bundles.
 */
class OnionRoundTripV24Test {

  private static final SecureRandom RANDOM = new SecureRandom();
  private static final SuiteId FAKE = TestSuites.FAKE_SUITE_ID;

  /** Shared, as signing an identity anchor takes long. */
  private static final List<OwnIdentity> IDENTITIES = new ArrayList<>();

  private static final List<KeyPair> FAKE_KEYS = new ArrayList<>();

  private Net net;
  private RecordStoreRateLimiter previousLookups;
  private RecordStoreRateLimiter previousReflections;

  static List<SuiteId> suites() {
    return List.of(TestPolicies.O_C1, TestPolicies.O_C2, FAKE);
  }

  static List<SuiteId> suitesWithCellsForARecord() {
    return List.of(TestPolicies.O_C1, TestPolicies.O_C2);
  }

  @BeforeAll
  static void createIdentities() throws Exception {
    for (int i = 0; i < 4; i++) {
      OwnIdentity identity = identity();
      KeyPair fake = suite(FAKE).keyAgreement().generateKeyPair();
      addHopKey(identity, fake.privateKey());
      IDENTITIES.add(identity);
      FAKE_KEYS.add(fake);
    }
  }

  @BeforeEach
  void setUp() {
    previousLookups =
        GarlicRouter.swapRecordLookupRateLimiterForTest(
            new RecordStoreRateLimiter(100, 60_000L, System.currentTimeMillis()));
    previousReflections =
        ReverseGarlic.swapReflectionRateLimiterForTest(
            new RecordStoreRateLimiter(100, 60_000L, System.currentTimeMillis()));
  }

  @AfterEach
  void tearDown() {
    GarlicRouter.swapRecordLookupRateLimiterForTest(previousLookups);
    ReverseGarlic.swapReflectionRateLimiterForTest(previousReflections);
  }

  @ParameterizedTest
  @MethodSource("suites")
  void anAckedDeliveryGoesOverThreeNodesAndItsAckComesBack(SuiteId id) throws Exception {
    net = new Net(id);
    OhId ohId = net.c.registerOh();
    OhId ackOhId = net.s.registerOh();

    net.s.send(net.ackedPacket(ohId, ackOhId));

    assertThat(net.pump()).as("packets between nodes, there and back").isEqualTo(6);
    assertThat(net.c.items(ohId))
        .singleElement()
        .satisfies(item -> assertThat(item.getPayload().toByteArray()).containsExactly(5, 6));
    assertThat(net.s.items(ackOhId))
        .singleElement()
        .satisfies(
            item -> {
              assertThat(item.getSessionTag().toByteArray()).isEqualTo(net.tag);
              assertThat(RoutingAck.parseFrom(item.getPayload()).getStatus())
                  .isEqualTo(RoutingAckSender.STATUS_STORED);
            });
  }

  // the record with its frame does not fit the small cells of the test suite
  @ParameterizedTest
  @MethodSource("suitesWithCellsForARecord")
  void aRecordStoredThroughAnOnionIsFoundThroughOne(SuiteId id) throws Exception {
    net = new Net(id);
    OhId ackOhId = net.s.registerOh();
    DhtRecordV24 record = channelRecord(TestRecords.secret());

    net.store(record);
    net.pump();
    net.lookup(record.getId(), record.signerId(), ackOhId);
    net.pump();

    assertThat(net.s.items(ackOhId))
        .singleElement()
        .satisfies(
            item -> {
              byte[] answer = item.getPayload().toByteArray();
              assertThat(answer[0]).isEqualTo(RecordLookupJob.RESPONSE_FOUND);
              assertThat(KademliaStore.parseFrom(ByteString.copyFrom(answer, 1, answer.length - 1)))
                  .isEqualTo(KademliaStore.newBuilder().setRecord(record.toProto()).build());
              assertThat(item.getSessionTag().toByteArray()).isEqualTo(net.tag);
            });
  }

  @ParameterizedTest
  @MethodSource("suites")
  void aLookupOfAnUnknownRecordIsAnsweredAsNotFound(SuiteId id) throws Exception {
    net = new Net(id);
    OhId ackOhId = net.s.registerOh();
    byte[] key = new byte[KademliaId.ID_LENGTH_BYTES];
    RANDOM.nextBytes(key);

    net.lookup(new KademliaId(key), TestRecords.secret(), ackOhId);

    awaitNotFound(ackOhId);
  }

  @Test
  void aRecordOfAnotherSignerAtTheLocationIsNotReturned() throws Exception {
    net = new Net(TestPolicies.O_C1);
    OhId ackOhId = net.s.registerOh();
    DhtRecordV24 record = channelRecord(TestRecords.secret());
    assertThat(net.c.context.getKadStoreManager().put(record)).isTrue();

    net.lookup(record.getId(), TestRecords.secret(), ackOhId);

    awaitNotFound(ackOhId);
  }

  @Test
  void aMailboxRecordIsNotReturnedAsAChannelRecord() throws Exception {
    net = new Net(TestPolicies.O_C1);
    OhId ackOhId = net.s.registerOh();
    DhtRecordV24 record =
        DhtRecordV24.create(
            TestSuites.registry(),
            DhtRecordV24.KIND_MAILBOX,
            TestRecords.secret(),
            new byte[DhtRecordLimits.STANDARD.mailboxRecordBytes()],
            System.currentTimeMillis());
    assertThat(net.c.context.getKadStoreManager().put(record)).isTrue();

    net.lookup(record.getId(), record.signerId(), ackOhId);

    awaitNotFound(ackOhId);
  }

  /** The longest answer goes back along a return path of every allowed length. */
  @ParameterizedTest
  @MethodSource("suitesWithCellsForARecord")
  void theLongestAnswerFitsEveryReturnPath(SuiteId id) throws Exception {
    OnionSuite of = suite(id);
    byte[] content = new byte[DhtRecordLimits.STANDARD.channelRecordBytes()];
    Arrays.fill(content, (byte) -1);
    byte[] payload =
        RecordLookupJob.answer(
            DhtRecordV24.create(
                TestSuites.registry(),
                DhtRecordV24.KIND_CHANNEL,
                TestRecords.secret(),
                content,
                System.currentTimeMillis()));
    byte[] layer =
        ReverseGarlic.deliverTaggedLayer(
            OhId.fromBytes(new byte[KademliaId.ID_LENGTH_BYTES]),
            new byte[FlaschenpostV2.SESSION_TAG_LEN],
            payload);
    byte[] key = of.keyAgreement().generateKeyPair().publicKey().bytes();
    for (int hops = 1; hops <= ReturnPath.MAX_HOPS; hops++) {
      List<ReturnPath.Hop> path =
          java.util.Collections.nCopies(
              hops, new ReturnPath.Hop(new KademliaId(new byte[20]), key));
      assertThat(ReverseGarlicV24.wrap(of, path, layer)).hasSize(of.cellSize());
    }
    // the room left with the longest path, for the numbers
    int spare = 0;
    List<ReturnPath.Hop> longest =
        java.util.Collections.nCopies(
            ReturnPath.MAX_HOPS, new ReturnPath.Hop(new KademliaId(new byte[20]), key));
    try {
      while (true) {
        ReverseGarlicV24.wrap(of, longest, Arrays.copyOf(layer, layer.length + spare + 1));
        spare++;
      }
    } catch (IllegalArgumentException full) {
      System.out.println("BUDGET " + id + " answer=" + payload.length + " spare=" + spare);
    }
  }

  private void awaitNotFound(OhId ackOhId) throws Exception {
    // the last node searches after a random delay, and answers from a job thread
    long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
    while (net.s.items(ackOhId).isEmpty() && System.nanoTime() < deadline) {
      net.pump();
      Thread.sleep(20);
    }
    assertAnswer(ackOhId, RecordLookupJob.RESPONSE_NOT_FOUND);
  }

  private static DhtRecordV24 channelRecord(byte[] secret) {
    return DhtRecordV24.create(
        TestSuites.registry(),
        DhtRecordV24.KIND_CHANNEL,
        secret,
        new byte[DhtRecordLimits.STANDARD.channelRecordBytes()],
        System.currentTimeMillis());
  }

  private void assertAnswer(OhId ackOhId, byte status) {
    assertThat(net.s.items(ackOhId))
        .singleElement()
        .satisfies(
            item -> {
              assertThat(item.getPayload().byteAt(0)).isEqualTo(status);
              assertThat(item.getSessionTag().toByteArray()).isEqualTo(net.tag);
            });
  }

  @Test
  void aRelayThatForbidsTheSuiteSendsNothingOn() throws Exception {
    net = new Net(TestPolicies.O_C2);
    OhId ohId = net.c.registerOh();
    OhId ackOhId = net.s.registerOh();
    byte[] packet = net.ackedPacket(ohId, ackOhId);
    net.b.forbid(TestPolicies.O_C2);

    net.s.send(packet);

    assertThat(net.pump()).as("S to A and A to B").isEqualTo(2);
    assertThat(net.c.items(ohId)).isEmpty();
    assertThat(net.s.items(ackOhId)).isEmpty();
  }

  @Test
  void aFinalNodeThatForbidsTheSuiteStoresNothing() throws Exception {
    net = new Net(TestPolicies.O_C2);
    OhId ohId = net.c.registerOh();
    OhId ackOhId = net.s.registerOh();
    byte[] packet = net.ackedPacket(ohId, ackOhId);
    net.c.forbid(TestPolicies.O_C2);

    net.s.send(packet);

    assertThat(net.pump()).isEqualTo(3);
    assertThat(net.c.items(ohId)).isEmpty();
    assertThat(net.s.items(ackOhId)).isEmpty();
  }

  @Test
  void aReturnPathOfAForbiddenSuiteLeavesTheMessageStoredWithoutAnAck() throws Exception {
    net = new Net(TestPolicies.O_C1);
    OhId ohId = net.c.registerOh();
    OhId ackOhId = net.s.registerOh();
    ReturnPathV24 back =
        new ReturnPathV24(
            suite(TestPolicies.O_C2),
            System.currentTimeMillis() / 1000 + 3600,
            ackOhId,
            net.tag,
            net.back(suite(TestPolicies.O_C2)).hops());
    byte[] packet =
        OnionOriginV24.deliverAcked(net.way, ohId, new byte[0], back, new byte[] {5}).orElseThrow();
    net.c.forbid(TestPolicies.O_C2);

    net.s.send(packet);

    assertThat(net.pump()).as("there, and nothing back").isEqualTo(3);
    assertThat(net.c.items(ohId)).hasSize(1);
    assertThat(net.s.items(ackOhId)).isEmpty();
  }

  /** The four nodes, each knowing the others and their bundles. */
  private static final class Net {
    final OnionSuite suite;
    final byte[] tag = new byte[FlaschenpostV2.SESSION_TAG_LEN];
    final Member s;
    final Member a;
    final Member b;
    final Member c;
    final HopDirectoryV24.Selection way;
    private final Map<KademliaId, Member> members = new LinkedHashMap<>();

    Net(SuiteId id) throws GeneralSecurityException, BundleException {
      suite = suite(id);
      RANDOM.nextBytes(tag);
      s = new Member(0);
      a = new Member(1);
      b = new Member(2);
      c = new Member(3);
      for (Member member : List.of(s, a, b, c)) {
        members.put(member.id(), member);
      }
      for (Member member : members.values()) {
        for (Member other : members.values()) {
          if (member != other) {
            member.addPeer(other);
          }
          member.context.getBundleVerifier().verify(bundle(other.index).signedBundle());
        }
      }
      way = selection(suite, a, b, c);
    }

    HopDirectoryV24.Selection back(OnionSuite of) {
      return selection(of, b, a, s);
    }

    ReturnPathV24 returnPath(OhId ackOhId) {
      return OnionOriginV24.returnPath(s.context.getSuiteRegistry(), back(suite), ackOhId, tag)
          .orElseThrow();
    }

    /** Sends a lookup of {@code key} that is answered into {@code ackOhId}. */
    void lookup(KademliaId key, byte[] signerId, OhId ackOhId) throws GeneralSecurityException {
      byte[] back = returnPath(ackOhId).serialize();
      byte[] lookup =
          ByteBuffer.allocate(1 + KademliaId.ID_LENGTH_BYTES + signerId.length + back.length)
              .put(FlaschenpostV2.CMD_RECORD_LOOKUP)
              .put(key.getBytes())
              .put(signerId)
              .put(back)
              .array();
      s.send(ReverseGarlicV24.wrap(suite, way.hops(), lookup));
    }

    /** Sends a store of {@code record} to the last node. */
    void store(DhtRecordV24 record) throws GeneralSecurityException {
      byte[] message = KademliaStore.newBuilder().setRecord(record.toProto()).build().toByteArray();
      byte[] layer =
          ByteBuffer.allocate(1 + 4 + message.length)
              .put(FlaschenpostV2.CMD_RECORD_STORE)
              .putInt(message.length)
              .put(message)
              .array();
      s.send(ReverseGarlicV24.wrap(suite, way.hops(), layer));
    }

    byte[] ackedPacket(OhId ohId, OhId ackOhId) {
      return OnionOriginV24.deliverAcked(
              way, ohId, new byte[0], returnPath(ackOhId), new byte[] {5, 6})
          .orElseThrow();
    }

    private HopDirectoryV24.Selection selection(OnionSuite of, Member... path) {
      if (!of.id().equals(FAKE)) {
        List<Fingerprint> fingerprints =
            Arrays.stream(path).map(m -> bundle(m.index).fingerprint()).toList();
        return HopDirectoryV24.select(s.context.getBundleVerifier(), List.of(of), fingerprints)
            .orElseThrow();
      }
      List<ReturnPath.Hop> hops =
          Arrays.stream(path)
              .map(m -> new ReturnPath.Hop(m.id(), FAKE_KEYS.get(m.index).publicKey().bytes()))
              .toList();
      return new HopDirectoryV24.Selection(of, hops, bundle(0).content().notAfter());
    }

    /**
     * Hands every packet written toward a peer to that node, until none is left.
     *
     * @return the number of packets that went from one node to another
     */
    int pump() {
      int count = 0;
      boolean moved = true;
      while (moved) {
        moved = false;
        for (Member from : members.values()) {
          for (var link : from.links.entrySet()) {
            for (byte[] packet : drain(link.getValue())) {
              GarlicRouter.handle(members.get(link.getKey()).context, packet);
              count++;
              moved = true;
              assertThat(count).isLessThan(100);
            }
          }
        }
      }
      return count;
    }
  }

  private static final class Member {
    final int index;
    final ServerContext context = ServerContext.buildDefaultServerContext();
    final Map<KademliaId, Peer> links = new LinkedHashMap<>();
    private final OutboundHandleStore handles;
    private final OutboundMailboxStore mailbox;

    Member(int index) {
      this.index = index;
      context.setProtocol24(true);
      context.setSuiteRegistry(TestSuites.registry());
      context.setOwnIdentity(IDENTITIES.get(index));
      context.setNodePolicy(TestNodePolicies.of(policy(null)));
      OutboundStore store = OutboundStore.inMemory();
      handles = store.handles();
      mailbox = store.mailbox();
      context.setOutboundService(new OutboundService(store));
    }

    KademliaId id() {
      return context.getOwnNodeId();
    }

    void forbid(SuiteId suite) {
      context.setNodePolicy(TestNodePolicies.of(policy(suite)));
    }

    void addPeer(Member other) {
      try {
        NodeId nodeId = NodeId.importPublic(NodeId.generateWithSimpleKey().exportPublic());
        Field field = NodeId.class.getDeclaredField("kademliaId");
        field.setAccessible(true);
        field.set(nodeId, other.id());
        Peer peer = new Peer("127.0.0.1", 9900 + other.index, nodeId);
        peer.setConnected(true);
        PeerTestSupport.initWriteBuffer(peer, 65536);
        context.getPeerList().add(peer);
        links.put(other.id(), peer);
      } catch (ReflectiveOperationException e) {
        throw new IllegalStateException(e);
      }
    }

    /** Sends a packet this node built toward its first hop, {@code A}. */
    void send(byte[] packet) {
      var parsed = (OnionPacketV24.Readable) OnionPacketV24.parse(TestSuites.registry(), packet);
      GarlicRouter.routeToNextHop(context, parsed.packet().getNextHop(), packet, 0);
    }

    OhId registerOh() {
      byte[] bytes = new byte[KademliaId.ID_LENGTH_BYTES];
      RANDOM.nextBytes(bytes);
      OhId id = OhId.fromBytes(bytes);
      long now = System.currentTimeMillis();
      handles.put(id, new OutboundHandleStore.HandleRecord(new byte[65], now, now + 60_000));
      return id;
    }

    List<MailItem> items(OhId id) {
      return mailbox.fetchMessages(id, 10, 0);
    }
  }

  private static List<byte[]> drain(Peer peer) {
    Lock lock = PeerTestSupport.writeBufferLock(peer);
    lock.lock();
    try {
      return drainLocked(peer);
    } finally {
      lock.unlock();
    }
  }

  private static List<byte[]> drainLocked(Peer peer) {
    ByteBuffer out = PeerTestSupport.writeBuffer(peer);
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

  private static PolicyService policy(SuiteId forbidden) {
    TestPolicies policies = new TestPolicies(TestRoots.TESTNET);
    var rules =
        List.of(TestPolicies.O_C1, TestPolicies.O_C2, FAKE).stream()
            .map(
                id ->
                    TestPolicies.rule(
                        id, id.equals(forbidden) ? SuiteState.FORBIDDEN : SuiteState.ACTIVE));
    var all =
        java.util.stream.Stream.concat(
                rules,
                java.util.stream.Stream.of(
                    TestPolicies.rule(TestPolicies.L_H1, SuiteState.PREFERRED),
                    TestPolicies.rule(TestPolicies.E_C1, SuiteState.PREFERRED)))
            .toList();
    return new PolicyService(
        TestSuites.registry(),
        policies.trusted(1, policies.signed(1, all)),
        new MemoryPolicyStore());
  }

  private static OnionSuite suite(SuiteId id) {
    return TestSuites.registry().onion(id).orElseThrow();
  }

  private static VerifiedBundle bundle(int index) {
    return IDENTITIES.get(index).speaker().orElseThrow().bundle();
  }

  private static OwnIdentity identity() throws Exception {
    Object policy = new Object();
    OwnIdentity identity =
        OwnIdentity.forNode(
            () -> System.currentTimeMillis() / 1000,
            new IdentityStore() {
              private IdentityState state;

              @Override
              public Optional<IdentityState> load() {
                return Optional.ofNullable(state);
              }

              @Override
              public void save(IdentityState next) {
                state = next;
              }
            },
            () ->
                new OwnBundlePolicy.Demand(
                    policy, 1, algIds -> true, List.of(TestPolicies.O_C1, TestPolicies.O_C2)));
    identity.refresh();
    return identity;
  }

  /** Adds a private key to those the identity hands out for onion layers. */
  private static void addHopKey(OwnIdentity identity, PrivateKey key) throws Exception {
    Field field = OwnIdentity.class.getDeclaredField("published");
    field.setAccessible(true);
    Object published = field.get(identity);
    RecordComponent[] parts = published.getClass().getRecordComponents();
    Object[] values = new Object[parts.length];
    Class<?>[] types = new Class<?>[parts.length];
    for (int i = 0; i < parts.length; i++) {
      parts[i].getAccessor().setAccessible(true);
      values[i] = parts[i].getAccessor().invoke(published);
      types[i] = parts[i].getType();
      if (parts[i].getName().equals("hopKeys")) {
        List<Object> keys = new ArrayList<>((List<?>) values[i]);
        keys.add(key);
        values[i] = List.copyOf(keys);
      }
    }
    Constructor<?> constructor = published.getClass().getDeclaredConstructor(types);
    constructor.setAccessible(true);
    field.set(identity, constructor.newInstance(values));
  }
}
