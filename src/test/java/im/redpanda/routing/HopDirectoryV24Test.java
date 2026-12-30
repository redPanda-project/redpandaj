package im.redpanda.routing;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.Command;
import im.redpanda.core.ServerContext;
import im.redpanda.core.TestNodePolicies;
import im.redpanda.crypto.SuiteId;
import im.redpanda.crypto.identity.BundleVerifier;
import im.redpanda.crypto.identity.Fingerprint;
import im.redpanda.crypto.identity.IdentityState;
import im.redpanda.crypto.identity.IdentityStore;
import im.redpanda.crypto.identity.OwnBundlePolicy;
import im.redpanda.crypto.identity.OwnIdentity;
import im.redpanda.crypto.identity.UnixClock;
import im.redpanda.crypto.identity.VerifiedBundle;
import im.redpanda.crypto.policy.MemoryPolicyStore;
import im.redpanda.crypto.policy.PolicyService;
import im.redpanda.crypto.policy.SuiteState;
import im.redpanda.crypto.policy.TestPolicies;
import im.redpanda.crypto.policy.TestRoots;
import im.redpanda.crypto.suite.OnionSuite;
import im.redpanda.crypto.suite.TestSuites;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.NodeId;
import im.redpanda.mailbox.OhId;
import im.redpanda.mailbox.OutboundHandleStore;
import im.redpanda.mailbox.OutboundMailboxStore;
import im.redpanda.mailbox.OutboundService;
import im.redpanda.mailbox.OutboundStore;
import im.redpanda.mailbox.ReturnPath;
import im.redpanda.mailbox.ReturnPathV24;
import im.redpanda.outbound.v1.MailItem;
import im.redpanda.transport.Peer;
import im.redpanda.transport.PeerTestSupport;
import java.nio.ByteBuffer;
import java.security.SecureRandom;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Hop selection from verified bundles, and what is built with a selection. */
class HopDirectoryV24Test {

  private static final SecureRandom RANDOM = new SecureRandom();
  private static final long DAY = 86_400;
  private static final long LIFETIME = TestSuites.registry().maxReturnPathLifetimeSeconds();
  private static final OnionSuite O_C1 = suite(TestPolicies.O_C1);
  private static final OnionSuite O_C2 = suite(TestPolicies.O_C2);

  /** Shared, as signing an identity anchor takes long. */
  private static OwnIdentity both;

  private static OwnIdentity onlyC1;
  private static OwnIdentity onlyC2;

  private ServerContext node;
  private OutboundMailboxStore mailbox;
  private OutboundHandleStore handles;

  @BeforeAll
  static void createIdentities() throws Exception {
    both = identity(0, TestPolicies.O_C1, TestPolicies.O_C2);
    // signed earlier, so its not_after comes first
    onlyC1 = identity(-5 * DAY, TestPolicies.O_C1);
    onlyC2 = identity(0, TestPolicies.O_C2);
  }

  @BeforeEach
  void setUp() throws Exception {
    node = node(SuiteState.PREFERRED, SuiteState.ACTIVE);
  }

  @Test
  void theKeysAreThoseOfTheBundlesWhateverAPeerListSays() throws Exception {
    Peer liar = peer(id(onlyC1));
    node.getPeerList().add(liar);

    var path = select(node, both, onlyC1).orElseThrow();

    assertThat(path.hops())
        .extracting(ReturnPath.Hop::kademliaId)
        .containsExactly(id(both), id(onlyC1));
    assertThat(path.hops().get(0).encryptionPub()).isEqualTo(hopKey(both));
    assertThat(path.hops().get(1).encryptionPub())
        .isEqualTo(hopKey(onlyC1))
        .isNotEqualTo(liar.getNodeId().getEncryptionPublicKeyBytes());
  }

  @Test
  void aHopWithoutAnAcceptableBundleGivesNoPath() throws Exception {
    AtomicLong now = new AtomicLong(System.currentTimeMillis() / 1000);
    AtomicBoolean accepted = new AtomicBoolean(true);
    BundleVerifier bundles =
        new BundleVerifier(TestSuites.registry(), now::get, algIds -> accepted.get());
    bundles.verify(bundle(both).signedBundle());
    List<OnionSuite> order = List.of(O_C1);
    List<Fingerprint> path = List.of(fingerprint(both));

    assertThat(HopDirectoryV24.select(bundles, order, path)).isPresent();
    assertThat(
            HopDirectoryV24.select(bundles, order, List.of(fingerprint(both), fingerprint(onlyC1))))
        .isEmpty();
    accepted.set(false);
    assertThat(HopDirectoryV24.select(bundles, order, path)).isEmpty();
    accepted.set(true);
    now.set(bundle(both).content().notAfter());
    assertThat(HopDirectoryV24.select(bundles, order, path)).isEmpty();
  }

  @Test
  void theSuiteIsTheFirstOfTheOwnOrderThatEveryHopAnnounces() throws Exception {
    ServerContext prefersC2 = node(SuiteState.ACTIVE, SuiteState.PREFERRED);

    assertThat(select(node, both).orElseThrow().suite()).isSameAs(O_C1);
    assertThat(select(prefersC2, both).orElseThrow().suite()).isSameAs(O_C2);
    assertThat(select(node, both, onlyC2).orElseThrow().suite()).isSameAs(O_C2);
    assertThat(select(prefersC2, both, onlyC1).orElseThrow().suite()).isSameAs(O_C1);
    assertThat(select(node, onlyC1, onlyC2)).isEmpty();
    assertThat(select(node)).isEmpty();
  }

  @Test
  void aForbiddenSuiteIsNotChosen() throws Exception {
    ServerContext strict = node(SuiteState.FORBIDDEN, SuiteState.ACTIVE);

    assertThat(select(strict, both).orElseThrow().suite()).isSameAs(O_C2);
    assertThat(select(strict, onlyC1)).isEmpty();
  }

  @Test
  void aSunsetSuiteIsNotChosenToSend() throws Exception {
    ServerContext sunset = node(SuiteState.SUNSET, SuiteState.ACTIVE);

    assertThat(select(sunset, both).orElseThrow().suite()).isSameAs(O_C2);
    assertThat(select(sunset, onlyC1)).isEmpty();
  }

  @Test
  void nothingIsSelectedOnProtocol23() throws Exception {
    node.setProtocol24(false);

    assertThat(select(node, both)).isEmpty();
  }

  @Test
  void aReturnPathNeverOutlivesTheHopKeys() throws Exception {
    var path = select(node, both, onlyC1).orElseThrow();
    assertThat(path.earliestNotAfter()).isEqualTo(bundle(onlyC1).content().notAfter());

    long before = System.currentTimeMillis() / 1000;
    ReturnPathV24 back = returnPath(path).orElseThrow();
    assertThat(back.expiresAt())
        .isBetween(before + LIFETIME, System.currentTimeMillis() / 1000 + LIFETIME);
    assertThat(back.suite()).isSameAs(path.suite());
    assertThat(back.hops()).isEqualTo(path.hops());

    var old = new HopDirectoryV24.Selection(path.suite(), path.hops(), before - 100);
    assertThat(returnPath(old).orElseThrow().expiresAt()).isEqualTo(before - 100 + LIFETIME);

    var tooLong =
        new HopDirectoryV24.Selection(
            path.suite(), Collections.nCopies(5, path.hops().get(0)), path.earliestNotAfter());
    assertThat(returnPath(tooLong)).isEmpty();
  }

  @Test
  void whatIsBuiltPassesTheRouter() throws Exception {
    OhId ohId = registerOh();
    OhId ackOhId = registerOh();
    var path = select(node, both, both).orElseThrow();
    byte[] tag = new byte[FlaschenpostV2.SESSION_TAG_LEN];
    tag[0] = 9;

    GarlicRouter.handle(node, OnionOriginV24.deliver(path, ohId, new byte[] {1}).orElseThrow());
    GarlicRouter.handle(
        node, OnionOriginV24.deliverTagged(path, ohId, tag, new byte[] {2}).orElseThrow());
    ReturnPathV24 back =
        OnionOriginV24.returnPath(node.getSuiteRegistry(), path, ackOhId, tag).orElseThrow();
    GarlicRouter.handle(
        node, OnionOriginV24.deliverAcked(path, ohId, tag, back, new byte[] {3}).orElseThrow());
    GarlicRouter.handle(
        node,
        OnionOriginV24.deliverAcked(path, ohId, new byte[0], back, new byte[] {4}).orElseThrow());

    assertThat(items(ohId))
        .extracting(item -> item.getPayload().byteAt(0))
        .containsExactlyInAnyOrder((byte) 1, (byte) 2, (byte) 3, (byte) 4);
    assertThat(items(ohId))
        .filteredOn(item -> !item.getSessionTag().isEmpty())
        .extracting(item -> item.getSessionTag().byteAt(0))
        .containsExactly((byte) 9, (byte) 9);
    assertThat(items(ackOhId)).hasSize(2);
  }

  @Test
  void aPacketForAnotherHopIsSentOnToIt() throws Exception {
    Peer next = peer(id(onlyC1));
    node.getPeerList().add(next);
    var path = select(node, both, onlyC1).orElseThrow();

    GarlicRouter.handle(
        node, OnionOriginV24.deliver(path, registerOh(), new byte[] {1}).orElseThrow());

    ByteBuffer out = PeerTestSupport.writeBuffer(next);
    out.flip();
    assertThat(out.get()).isEqualTo(Command.FLASCHENPOST_V2);
    byte[] sent = new byte[out.getInt()];
    out.get(sent);
    var parsed = (OnionPacketV24.Readable) OnionPacketV24.parse(node.getSuiteRegistry(), sent);
    assertThat(parsed.packet().getNextHop()).isEqualTo(id(onlyC1));
  }

  @Test
  void aPayloadThatDoesNotFitGivesNoPacket() throws Exception {
    var path = select(node, both).orElseThrow();

    assertThat(OnionOriginV24.deliver(path, registerOh(), new byte[O_C1.cellSize()])).isEmpty();
  }

  private static Optional<HopDirectoryV24.Selection> select(
      ServerContext context, OwnIdentity... hops) {
    return HopDirectoryV24.select(
        context, java.util.Arrays.stream(hops).map(HopDirectoryV24Test::fingerprint).toList());
  }

  private Optional<ReturnPathV24> returnPath(HopDirectoryV24.Selection path) {
    return OnionOriginV24.returnPath(
        node.getSuiteRegistry(), path, registerOh(), new byte[FlaschenpostV2.SESSION_TAG_LEN]);
  }

  private static VerifiedBundle bundle(OwnIdentity identity) {
    return identity.speaker().orElseThrow().bundle();
  }

  private static Fingerprint fingerprint(OwnIdentity identity) {
    return bundle(identity).fingerprint();
  }

  private static KademliaId id(OwnIdentity identity) {
    return KademliaId.fromFingerprint(fingerprint(identity));
  }

  private static byte[] hopKey(OwnIdentity identity) {
    return bundle(identity).content().kemKeys().get(0).bytes();
  }

  /** A connected peer under this id that holds a key of its own. */
  private static Peer peer(KademliaId id) throws ReflectiveOperationException {
    NodeId nodeId = NodeId.importPublic(NodeId.generateWithSimpleKey().exportPublic());
    var field = NodeId.class.getDeclaredField("kademliaId");
    field.setAccessible(true);
    field.set(nodeId, id);
    Peer peer = new Peer("127.0.0.1", 9803, nodeId);
    peer.setConnected(true);
    PeerTestSupport.initWriteBuffer(peer, 65536);
    return peer;
  }

  private static OnionSuite suite(SuiteId id) {
    return TestSuites.registry().onion(id).orElseThrow();
  }

  /** An identity whose bundle announces these suites, signed {@code offset} seconds from now. */
  private static OwnIdentity identity(long offset, SuiteId... announced) throws Exception {
    Object policy = new Object();
    UnixClock clock = () -> System.currentTimeMillis() / 1000 + offset;
    OwnIdentity identity =
        OwnIdentity.forNode(
            clock,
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
            () -> new OwnBundlePolicy.Demand(policy, 1, algIds -> true, List.of(announced)));
    identity.refresh();
    return identity;
  }

  /** The node {@code both} with these states of O-C1 and O-C2, knowing all three bundles. */
  private ServerContext node(SuiteState ofC1, SuiteState ofC2) throws Exception {
    TestPolicies policies = new TestPolicies(TestRoots.TESTNET);
    ServerContext context = ServerContext.buildDefaultServerContext();
    context.setProtocol24(true);
    context.setSuiteRegistry(TestSuites.registry());
    context.setOwnIdentity(both);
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
                            TestPolicies.rule(TestPolicies.O_C1, ofC1),
                            TestPolicies.rule(TestPolicies.O_C2, ofC2),
                            TestPolicies.rule(TestPolicies.E_C1, SuiteState.PREFERRED)))),
                new MemoryPolicyStore())));
    OutboundStore store = OutboundStore.inMemory();
    handles = store.handles();
    mailbox = store.mailbox();
    context.setOutboundService(new OutboundService(store, new KademliaId()));
    for (OwnIdentity identity : List.of(both, onlyC1, onlyC2)) {
      context.getBundleVerifier().verify(bundle(identity).signedBundle());
    }
    return context;
  }

  /** In the store of the node built last. */
  private OhId registerOh() {
    byte[] bytes = new byte[KademliaId.ID_LENGTH_BYTES];
    RANDOM.nextBytes(bytes);
    OhId id = OhId.fromBytes(bytes);
    long now = System.currentTimeMillis();
    handles.put(id, new OutboundHandleStore.HandleRecord(new byte[65], now, now + 60_000));
    return id;
  }

  private List<MailItem> items(OhId id) {
    return mailbox.fetchMessages(id, 10, 0);
  }
}
