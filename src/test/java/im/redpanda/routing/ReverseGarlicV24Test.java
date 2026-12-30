package im.redpanda.routing;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.Command;
import im.redpanda.core.ServerContext;
import im.redpanda.core.TestNodePolicies;
import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.Layer;
import im.redpanda.crypto.SuiteId;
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
import im.redpanda.transport.Peer;
import im.redpanda.transport.PeerTestSupport;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

/** Reverse garlic along a return path of protocol 24. */
class ReverseGarlicV24Test {

  private static final SecureRandom RANDOM = new SecureRandom();
  private static final byte[] PAYLOAD = "r-ack".getBytes(StandardCharsets.UTF_8);
  private static final int HOPS = 3;

  private final List<KeyPair> hopKeys = new ArrayList<>();
  private final List<KademliaId> hopIds = new ArrayList<>();
  private ServerContext relay;
  private Peer relayToFirstHop;
  private OutboundHandleStore handleStore;
  private OutboundMailboxStore mailboxStore;
  private RecordStoreRateLimiter previousLimiter;

  static Stream<OnionSuite> suites() {
    return TestSuites.registry().shipped(Layer.ONION).stream()
        .map(id -> TestSuites.registry().onion(id).orElseThrow());
  }

  private static OnionSuite suite(String name) {
    return suites().filter(s -> s.name().equals(name)).findFirst().orElseThrow();
  }

  @BeforeEach
  void setUp() {
    relay = ServerContext.buildDefaultServerContext();
    OutboundStore outboundStore = OutboundStore.inMemory();
    handleStore = outboundStore.handles();
    mailboxStore = outboundStore.mailbox();
    relay.setOutboundService(new OutboundService(outboundStore, new KademliaId()));
    relay.setSuiteRegistry(TestSuites.registry());
    // O-C2 is forbidden, everything else is in use
    TestPolicies policies = new TestPolicies(TestRoots.TESTNET);
    relay.setNodePolicy(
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
                            TestPolicies.rule(SuiteId.of(0xFF01), SuiteState.ACTIVE),
                            TestPolicies.rule(TestPolicies.O_C2, SuiteState.FORBIDDEN),
                            TestPolicies.rule(TestPolicies.E_C1, SuiteState.PREFERRED)))),
                new MemoryPolicyStore())));

    NodeId firstHop = NodeId.generateWithSimpleKey();
    relayToFirstHop = new Peer("127.0.0.1", 9603, firstHop);
    relayToFirstHop.setConnected(true);
    PeerTestSupport.initWriteBuffer(relayToFirstHop, 65536);
    relay.getPeerList().add(relayToFirstHop);
    hopIds.add(firstHop.getKademliaId());
    for (int i = 1; i < HOPS; i++) {
      hopIds.add(new KademliaId());
    }

    previousLimiter =
        ReverseGarlic.swapReflectionRateLimiterForTest(
            new RecordStoreRateLimiter(1_000, 60_000L, System.currentTimeMillis()));
  }

  @AfterEach
  void tearDown() {
    ReverseGarlic.swapReflectionRateLimiterForTest(previousLimiter);
  }

  @ParameterizedTest
  @MethodSource("suites")
  void theOnionPeelsHopByHopToTheTaggedDelivery(OnionSuite suite) throws Exception {
    // O-C2 is forbidden here, see theForbiddenSuiteIsNotUsed
    if (suite.name().equals("O-C2")) {
      relay.setNodePolicy(acceptingOnly(TestPolicies.O_C2));
    }
    ReturnPathV24 path = path(suite, in(3600), HOPS);

    ReverseGarlicV24.sendTaggedPayload(relay, path, PAYLOAD);

    List<byte[]> frames = frames();
    assertThat(frames).hasSize(1);
    byte[] packet = frames.get(0);
    for (int i = 0; i < HOPS; i++) {
      OnionPacketV24 parsed =
          ((OnionPacketV24.Readable) OnionPacketV24.parse(TestSuites.registry(), packet)).packet();
      assertThat(parsed.getSuite()).isSameAs(suite);
      assertThat(parsed.getNextHop()).isEqualTo(hopIds.get(i));
      ByteBuffer plaintext = ByteBuffer.wrap(parsed.decryptLayer(hopKeys.get(i).privateKey()));
      if (i < HOPS - 1) {
        assertThat(plaintext.get()).isEqualTo(FlaschenpostV2.CMD_FORWARD);
        KademliaId next = KademliaId.fromBuffer(plaintext);
        byte[] body = new byte[plaintext.remaining()];
        plaintext.get(body);
        packet = OnionPacketV24.buildPacket(suite, i, next, body);
      } else {
        assertThat(plaintext.get()).isEqualTo(FlaschenpostV2.CMD_DELIVER_TAGGED);
        assertThat(OhId.readGarlicSlot(plaintext)).isEqualTo(path.ackOhId());
        byte[] tag = new byte[16];
        plaintext.get(tag);
        assertThat(tag).isEqualTo(path.ackSessionTag());
        byte[] payload = new byte[plaintext.getInt()];
        plaintext.get(payload);
        assertThat(payload).isEqualTo(PAYLOAD);
        assertThat(plaintext.hasRemaining()).isFalse();
      }
    }
  }

  @Test
  void theForbiddenSuiteIsNotUsed() throws Exception {
    ReverseGarlicV24.sendTaggedPayload(relay, path(suite("O-C2"), in(3600), 1), PAYLOAD);
    ReturnPathV24 direct = path(suite("O-C2"), in(3600), 0);
    register(direct.ackOhId());
    ReverseGarlicV24.sendTaggedPayload(relay, direct, PAYLOAD);

    assertThat(frames()).isEmpty();
    assertThat(mailboxStore.fetchMessages(direct.ackOhId(), 10, 0)).isEmpty();
  }

  @Test
  void anExpiredOrTooDistantPathIsNotUsed() throws Exception {
    OnionSuite suite = suite("O-C1");
    for (long expiresAt : new long[] {in(-1), in(2 * 86_400)}) {
      ReverseGarlicV24.sendTaggedPayload(relay, path(suite, expiresAt, 1), PAYLOAD);
      ReturnPathV24 direct = path(suite, expiresAt, 0);
      register(direct.ackOhId());
      ReverseGarlicV24.sendTaggedPayload(relay, direct, PAYLOAD);

      assertThat(mailboxStore.fetchMessages(direct.ackOhId(), 10, 0)).isEmpty();
    }
    assertThat(frames()).isEmpty();
  }

  @Test
  void withoutAPolicyNothingIsSent() throws Exception {
    relay.setNodePolicy(null);

    ReverseGarlicV24.sendTaggedPayload(relay, path(suite("O-C1"), in(3600), 1), PAYLOAD);

    assertThat(frames()).isEmpty();
  }

  @Test
  void aPathWithoutHopsIsDeliveredHere() throws Exception {
    ReturnPathV24 direct = path(suite("O-C1"), in(3600), 0);
    register(direct.ackOhId());

    ReverseGarlicV24.sendTaggedPayload(relay, direct, PAYLOAD);

    assertThat(mailboxStore.fetchMessages(direct.ackOhId(), 10, 0)).hasSize(1);
  }

  @Test
  void aBadHopKeyOrAnOversizedPayloadIsDroppedWithoutAnException() throws Exception {
    OnionSuite suite = suite("O-C1");
    ReturnPathV24 degenerate =
        new ReturnPathV24(
            suite,
            in(3600),
            randomOhId(),
            new byte[16],
            List.of(new ReturnPath.Hop(hopIds.get(0), new byte[32])));

    ReverseGarlicV24.sendTaggedPayload(relay, degenerate, PAYLOAD);
    ReverseGarlicV24.sendTaggedPayload(relay, path(suite, in(3600), 1), new byte[suite.cellSize()]);

    assertThat(frames()).isEmpty();
  }

  @Test
  void bothFormatsShareOneReflectionLimit() throws Exception {
    OnionSuite suite = suite("O-C1");
    ReturnPathV24 path = path(suite, in(3600), 1);
    ReturnPath old =
        new ReturnPath(
            randomOhId(),
            new byte[16],
            List.of(new ReturnPath.Hop(hopIds.get(0), hopKeys.get(0).publicKey().bytes())));

    oneToken();
    ReverseGarlic.sendTaggedPayload(relay, old, PAYLOAD);
    ReverseGarlicV24.sendTaggedPayload(relay, path, PAYLOAD);
    assertThat(frames()).as("protocol 23 took the token").hasSize(1);

    oneToken();
    ReverseGarlicV24.sendTaggedPayload(relay, path, PAYLOAD);
    ReverseGarlic.sendTaggedPayload(relay, old, PAYLOAD);
    assertThat(frames()).as("protocol 24 took the token").hasSize(1);
  }

  @ParameterizedTest
  @ValueSource(ints = {1, ReturnPath.MAX_HOPS})
  void theLargestPayloadFitsAndOneByteMoreDoesNot(int count) throws Exception {
    OnionSuite suite = suite("O-C1");
    while (hopIds.size() < count) {
      hopIds.add(new KademliaId());
    }
    ReturnPathV24 path = path(suite, in(3600), count);
    int bodyHeader = OnionPacketV24.bodyHeaderLength(suite);
    int tagLength = suite.aead().tagLength();
    // the delivery layer, then per further hop the command, the next hop and a layer around it
    int largest =
        OnionPacketV24.maxCiphertextLength(suite)
            - tagLength
            - (1 + 20 + 16 + 4)
            - (count - 1) * (1 + 20 + bodyHeader + tagLength);

    ReverseGarlicV24.sendTaggedPayload(relay, path, new byte[largest]);
    assertThat(frames()).hasSize(1);

    ReverseGarlicV24.sendTaggedPayload(relay, path, new byte[largest + 1]);
    assertThat(frames()).isEmpty();
  }

  private static void oneToken() {
    ReverseGarlic.swapReflectionRateLimiterForTest(
        new RecordStoreRateLimiter(1, 60_000L, System.currentTimeMillis()));
  }

  private static im.redpanda.core.NodePolicy acceptingOnly(SuiteId onion) {
    TestPolicies policies = new TestPolicies(TestRoots.TESTNET);
    return TestNodePolicies.of(
        new PolicyService(
            TestSuites.registry(),
            policies.trusted(
                1,
                policies.signed(
                    1,
                    List.of(
                        TestPolicies.rule(TestPolicies.L_H1, SuiteState.PREFERRED),
                        TestPolicies.rule(onion, SuiteState.PREFERRED),
                        TestPolicies.rule(TestPolicies.E_C1, SuiteState.PREFERRED)))),
            new MemoryPolicyStore()));
  }

  private static long in(long seconds) {
    return System.currentTimeMillis() / 1000 + seconds;
  }

  private static OhId randomOhId() {
    byte[] bytes = new byte[KademliaId.ID_LENGTH_BYTES];
    RANDOM.nextBytes(bytes);
    return OhId.fromBytes(bytes);
  }

  private void register(OhId ohId) {
    long now = System.currentTimeMillis();
    handleStore.put(ohId, new OutboundHandleStore.HandleRecord(new byte[65], now, now + 60_000));
  }

  /** A path over the first {@code count} hops, with fresh keys of the suite for them. */
  private ReturnPathV24 path(OnionSuite suite, long expiresAt, int count)
      throws GeneralSecurityException {
    hopKeys.clear();
    List<ReturnPath.Hop> hops = new ArrayList<>();
    for (int i = 0; i < count; i++) {
      KeyPair key = suite.keyAgreement().generateKeyPair();
      hopKeys.add(key);
      hops.add(new ReturnPath.Hop(hopIds.get(i), key.publicKey().bytes()));
    }
    byte[] tag = new byte[16];
    Arrays.fill(tag, (byte) 9);
    return new ReturnPathV24(suite, expiresAt, randomOhId(), tag, hops);
  }

  /** Drains the packets the relay wrote toward the first hop. */
  private List<byte[]> frames() {
    ByteBuffer out = PeerTestSupport.writeBuffer(relayToFirstHop);
    out.flip();
    List<byte[]> frames = new ArrayList<>();
    while (out.hasRemaining()) {
      assertThat(out.get()).isEqualTo(Command.FLASCHENPOST_V2);
      byte[] packet = new byte[out.getInt()];
      out.get(packet);
      frames.add(packet);
    }
    out.clear();
    return frames;
  }
}
