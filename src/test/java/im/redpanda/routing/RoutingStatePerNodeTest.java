package im.redpanda.routing;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.ByteString;
import im.redpanda.core.Command;
import im.redpanda.core.ServerContext;
import im.redpanda.crypto.suite.Protocol23Suites;
import im.redpanda.dht.ChannelDht;
import im.redpanda.dht.KadContent;
import im.redpanda.dht.KademliaSearchJob;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.NodeId;
import im.redpanda.ops.Log;
import im.redpanda.proto.KademliaStore;
import im.redpanda.transport.Peer;
import im.redpanda.transport.PeerTestSupport;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.Appender;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.Test;

/** Two nodes in one JVM do not share what routing remembers, limits and counts. */
class RoutingStatePerNodeTest {

  private final ServerContext a = ServerContext.buildDefaultServerContext();
  private final ServerContext b = ServerContext.buildDefaultServerContext();

  @Test
  void theSameOnionPacketIsHandledByBothNodesAndOnceByEach() throws Exception {
    NodeId nextHop = NodeId.generateWithSimpleKey();
    byte[] layer =
        FlaschenpostV2.encryptLayer(
            Protocol23Suites.onion(),
            nextHop.encryptionPublicKey(),
            nextHop.getKademliaId(),
            new byte[] {FlaschenpostV2.CMD_DELIVER});
    byte[] packet =
        FlaschenpostV2.buildPacket(Protocol23Suites.onion(), 4711, nextHop.getKademliaId(), layer);
    Peer fromA = connect(a, nextHop);
    Peer fromB = connect(b, nextHop);

    for (ServerContext node : new ServerContext[] {a, b}) {
      GarlicRouter.handle(node, packet);
      GarlicRouter.handle(node, packet);
    }

    int oneFrame = 1 + 4 + packet.length;
    assertThat(PeerTestSupport.writeBuffer(fromA).position()).isEqualTo(oneFrame);
    assertThat(PeerTestSupport.writeBuffer(fromB).position()).isEqualTo(oneFrame);
    assertThat(PeerTestSupport.writeBuffer(fromB).get(0)).isEqualTo(Command.FLASCHENPOST_V2);
  }

  @Test
  void aGarlicMessageSeenByOneNodeIsNewToTheOther() {
    NodeId target = NodeId.importPublic(NodeId.generateWithSimpleKey().exportPublic());
    byte[] content = new GarlicMessage(a, target).getContent();

    assertThat(a.getGmStoreManager().put(new GarlicMessage(a, content))).isFalse();
    assertThat(b.getGmStoreManager().put(new GarlicMessage(b, content))).isFalse();
    assertThat(a.getGmStoreManager().put(new GarlicMessage(a, content))).isTrue();
  }

  @Test
  void aSearchAtOneNodeDoesNotKeepTheOtherFromSearching() {
    KademliaId key = new KademliaId();

    new KademliaSearchJob(a, key).init();

    assertThat(a.getSearchBlacklist().getEntries()).containsKey(key);
    assertThat(b.getSearchBlacklist().getEntries()).doesNotContainKey(key);
  }

  @Test
  void usingUpTheBucketsOfOneNodeLeavesThoseOfTheOtherFull() {
    long now = System.currentTimeMillis();
    a.getRoutingState().setReflectionRateLimiter(new RecordStoreRateLimiter(1, 3_600_000L, now));
    for (int i = 0; i < RecordStoreRateLimiter.DEFAULT_CAPACITY; i++) {
      a.getRoutingState().getRecordStoreRateLimiter().tryAcquire(now);
      a.getRoutingState().getRecordLookupRateLimiter().tryAcquire(now);
      ReverseGarlic.tryAcquireReflection(a);
    }

    assertThat(a.getRoutingState().getRecordStoreRateLimiter().tryAcquire(now)).isFalse();
    assertThat(a.getRoutingState().getRecordLookupRateLimiter().tryAcquire(now)).isFalse();
    assertThat(ReverseGarlic.tryAcquireReflection(a)).isFalse();
    assertThat(b.getRoutingState().getRecordStoreRateLimiter().tryAcquire(now)).isTrue();
    assertThat(b.getRoutingState().getRecordLookupRateLimiter().tryAcquire(now)).isTrue();
    assertThat(ReverseGarlic.tryAcquireReflection(b)).isTrue();
    assertThat(GarlicRouter.tryAcquireSizeMismatchWarn(a, now)).isTrue();
    assertThat(GarlicRouter.tryAcquireSizeMismatchWarn(b, now)).isTrue();
  }

  @Test
  void aRecordStoreOverTheLimitOfOneNodeIsStoredByTheOther() throws Exception {
    long now = System.currentTimeMillis();
    // used up at a time ahead of the clock, so nothing is refilled while the test runs
    RecordStoreRateLimiter full = a.getRoutingState().getRecordStoreRateLimiter();
    while (full.tryAcquire(now + 3_600_000L)) {}
    byte[] secret = new byte[32];
    secret[0] = 1;
    KadContent record =
        ChannelDht.buildRecordContent(secret, new byte[ChannelDht.RECORD_SIZE_BYTES], now);
    byte[] store =
        KademliaStore.newBuilder()
            .setTimestamp(record.getTimestamp())
            .setPublicKey(ByteString.copyFrom(record.getPubkey()))
            .setContent(ByteString.copyFrom(record.getContent()))
            .setSignature(ByteString.copyFrom(record.getSignature()))
            .build()
            .toByteArray();
    byte[] command =
        ByteBuffer.allocate(1 + 4 + store.length)
            .put(FlaschenpostV2.CMD_RECORD_STORE)
            .putInt(store.length)
            .put(store)
            .array();

    GarlicRouter.handle(a, packetFor(a.getNodeId(), command));
    GarlicRouter.handle(b, packetFor(b.getNodeId(), command));

    KademliaId key = ChannelDht.rendezvousKademliaId(secret, now);
    assertThat(b.getKadStoreManager().get(key)).isNotNull();
    assertThat(a.getKadStoreManager().get(key)).isNull();
  }

  @Test
  void aNodeWithProtocol24DoesNotLogWhatItRemembersOfPackets() {
    a.setProtocol24(true);
    a.getSeenPackets().putPacket(1);
    a.getSeenPackets().putLayer(new byte[] {1});
    List<String> lines = new ArrayList<>();
    Appender appender =
        new AbstractAppender("cleanUpLines", null, null, true, Property.EMPTY_ARRAY) {
          @Override
          public void append(LogEvent event) {
            lines.add(event.getMessage().getFormattedMessage());
          }
        };
    appender.start();
    LoggerContext logging = (LoggerContext) LogManager.getContext(false);
    LoggerConfig logger = new LoggerConfig(Log.class.getName(), Level.ALL, false);
    logger.addAppender(appender, Level.ALL, null);
    logging.getConfiguration().addLogger(Log.class.getName(), logger);
    logging.updateLoggers();
    try {
      new GMManagerCleanJobs(a).work();
    } finally {
      logging.getConfiguration().removeLogger(Log.class.getName());
      logging.updateLoggers();
      appender.stop();
    }

    assertThat(lines)
        .contains("remaining entries in GMStoreManager after cleanup: 0 v2: 0 v2 layers: 0");
  }

  @Test
  void parkedDepositsPathTestsAndDropsAreCountedPerNode() {
    a.setProtocol24(true);
    b.setProtocol24(true);

    a.getRoutingState().getPendingRetries().incrementAndGet();
    a.getRoutingState().getCountSuccess().incrementAndGet();
    RoutingDrops.ONION_NO_ROUTE.record(a);

    assertThat(b.getRoutingState().getPendingRetries()).hasValue(0);
    assertThat(PeerPerformanceTestGarlicMessageJob.getCountSuccess(b)).isZero();
    assertThat(RoutingDrops.ONION_NO_ROUTE.count(b)).isZero();
    assertThat(RoutingDrops.ONION_NO_ROUTE.count(a)).isOne();
  }

  /** A packet of protocol 23 with {@code plaintext} for the node itself. */
  private static byte[] packetFor(NodeId node, byte[] plaintext) throws Exception {
    byte[] layer =
        FlaschenpostV2.encryptLayer(
            Protocol23Suites.onion(), node.encryptionPublicKey(), node.getKademliaId(), plaintext);
    return FlaschenpostV2.buildPacket(Protocol23Suites.onion(), 4712, node.getKademliaId(), layer);
  }

  private static Peer connect(ServerContext node, NodeId to) {
    Peer peer = new Peer("127.0.0.1", 9901, to);
    peer.setConnected(true);
    PeerTestSupport.initWriteBuffer(peer, 8192);
    node.getPeerList().add(peer);
    return peer;
  }
}
