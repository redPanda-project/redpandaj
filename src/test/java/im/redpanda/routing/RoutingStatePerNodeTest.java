package im.redpanda.routing;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.Command;
import im.redpanda.core.ServerContext;
import im.redpanda.crypto.suite.Protocol23Suites;
import im.redpanda.dht.KademliaSearchJob;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.NodeId;
import im.redpanda.transport.Peer;
import im.redpanda.transport.PeerTestSupport;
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
    for (int i = 0; i < RecordStoreRateLimiter.DEFAULT_CAPACITY; i++) {
      a.getRoutingState().getRecordStoreRateLimiter().tryAcquire(now);
      a.getRoutingState().getRecordLookupRateLimiter().tryAcquire(now);
      ReverseGarlic.tryAcquireReflection(a);
    }

    assertThat(b.getRoutingState().getRecordStoreRateLimiter().tryAcquire(now)).isTrue();
    assertThat(b.getRoutingState().getRecordLookupRateLimiter().tryAcquire(now)).isTrue();
    assertThat(ReverseGarlic.tryAcquireReflection(b)).isTrue();
    assertThat(GarlicRouter.tryAcquireSizeMismatchWarn(a, now)).isTrue();
    assertThat(GarlicRouter.tryAcquireSizeMismatchWarn(b, now)).isTrue();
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

  private static Peer connect(ServerContext node, NodeId to) {
    Peer peer = new Peer("127.0.0.1", 9901, to);
    peer.setConnected(true);
    PeerTestSupport.initWriteBuffer(peer, 8192);
    node.getPeerList().add(peer);
    return peer;
  }
}
