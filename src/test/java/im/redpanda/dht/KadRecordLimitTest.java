package im.redpanda.dht;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.ByteString;
import im.redpanda.core.ServerContext;
import im.redpanda.dht.nodeinfo.GMEntryPointModel;
import im.redpanda.dht.nodeinfo.NodeInfoModel;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.NodeId;
import im.redpanda.proto.KademliaGetAnswer;
import im.redpanda.proto.KademliaStore;
import im.redpanda.routing.graph.Node;
import im.redpanda.transport.Peer;
import im.redpanda.transport.PeerTestSupport;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Records above the limit are dropped quietly: not stored, not acknowledged, no disconnect. */
class KadRecordLimitTest {

  private static KadContent signed(int size) {
    NodeId author = NodeId.generateWithSimpleKey();
    KadContent content =
        new KadContent(System.currentTimeMillis(), author.exportPublic(), new byte[size]);
    content.signWith(author);
    return content;
  }

  private static byte[] store(KadContent content) {
    return KademliaStore.newBuilder()
        .setJobId(5)
        .setTimestamp(content.getTimestamp())
        .setPublicKey(ByteString.copyFrom(content.getPubkey()))
        .setContent(ByteString.copyFrom(content.getContent()))
        .setSignature(ByteString.copyFrom(content.getSignature()))
        .build()
        .toByteArray();
  }

  private static Peer peer() {
    Peer peer = new Peer("127.0.0.1", 1234);
    peer.setConnected(true);
    PeerTestSupport.initWriteBuffer(peer, 256);
    return peer;
  }

  /** The agreed limit; a change here is a decision, not a refactoring. */
  @Test
  void theLimitIs64KiB() {
    assertThat(KadStoreManager.MAX_RECORD_CONTENT_BYTES).isEqualTo(65536);
  }

  @Test
  void aRecordOfTheMaximumSizeIsStoredAndAcknowledged() throws Exception {
    ServerContext context = ServerContext.buildDefaultServerContext();
    KadContent record = signed(KadStoreManager.MAX_RECORD_CONTENT_BYTES);
    Peer peer = peer();

    new KademliaCommandHandler(context).handleKademliaStore(peer, store(record));

    assertThat(context.getKadStoreManager().get(record.getId())).isNotNull();
    assertThat(PeerTestSupport.writeBuffer(peer).position()).isPositive();
  }

  @Test
  void aLargerRecordIsDroppedWithoutAnswerAndWithoutDisconnect() throws Exception {
    ServerContext context = ServerContext.buildDefaultServerContext();
    KadContent record = signed(KadStoreManager.MAX_RECORD_CONTENT_BYTES + 1);
    Peer peer = peer();

    new KademliaCommandHandler(context).handleKademliaStore(peer, store(record));

    assertThat(context.getKadStoreManager().get(record.getId())).isNull();
    assertThat(PeerTestSupport.writeBuffer(peer).position()).as("no acknowledgement").isZero();
    assertThat(peer.isConnected()).isTrue();
  }

  @Test
  void aSearchGetsARecordOfTheMaximumSize() throws Exception {
    ServerContext context = ServerContext.buildDefaultServerContext();
    Search search = new Search(context);

    new KademliaCommandHandler(context).handleKademliaGetAnswer(peer(), answer(signed(65536)));

    assertThat(search.received).hasSize(1);
  }

  @Test
  void aLargerRecordInAnAnswerIsDroppedWithoutDisconnect() throws Exception {
    ServerContext context = ServerContext.buildDefaultServerContext();
    Search search = new Search(context);
    Peer peer = peer();

    new KademliaCommandHandler(context).handleKademliaGetAnswer(peer, answer(signed(65537)));

    assertThat(search.received).isEmpty();
    assertThat(peer.isConnected()).isTrue();
  }

  /**
   * The largest record of the node itself: ten entry points (the most that are published), each
   * with the longest address a node takes, and the service. It has to stay far below the limit.
   */
  @Test
  void theLargestNodeInfoRecordIsFarBelowTheLimit() {
    ServerContext context = ServerContext.buildDefaultServerContext();
    NodeInfoModel model = new NodeInfoModel();
    for (int i = 0; i < 10; i++) {
      Node node = new Node(context, NodeId.generateWithSimpleKey());
      // only the longest address a node takes gets in
      for (int length = 1000; node.latestSeenConnectionPoint() == null; length--) {
        node.addConnectionPoint("f".repeat(length), 65535);
      }
      Node.ConnectionPoint point = node.latestSeenConnectionPoint();
      assertThat(point.getIp()).hasSize(64);
      GMEntryPointModel entryPoint = new GMEntryPointModel(node.getNodeId());
      entryPoint.setIp(point.getIp());
      entryPoint.setPort(point.getPort());
      model.addEntryPoint(entryPoint);
    }
    model.setUptime(100);
    model.addService("outbound_v1");

    assertThat(model.export().getBytes(StandardCharsets.UTF_8).length).isBetween(1000, 65536 / 8);
  }

  private static final int SEARCH_JOB_ID = 77;

  private static final class Search extends KademliaSearchJob {
    private final List<KadContent> received = new ArrayList<>();

    Search(ServerContext context) {
      super(context, new KademliaId());
      context.getJobRegistry().register(SEARCH_JOB_ID, this);
    }

    @Override
    public void ack(KadContent content, Peer peer) {
      received.add(content);
    }
  }

  private static byte[] answer(KadContent content) {
    return KademliaGetAnswer.newBuilder()
        .setAckId(SEARCH_JOB_ID)
        .setTimestamp(content.getTimestamp())
        .setPublicKey(ByteString.copyFrom(content.getPubkey()))
        .setContent(ByteString.copyFrom(content.getContent()))
        .setSignature(ByteString.copyFrom(content.getSignature()))
        .build()
        .toByteArray();
  }

  @Test
  void theStoreItselfRefusesALargeRecordSoItIsNeverPassedOn() {
    ServerContext context = ServerContext.buildDefaultServerContext();
    KadContent record = signed(KadStoreManager.MAX_RECORD_CONTENT_BYTES + 1);

    assertThat(context.getKadStoreManager().put(record)).isFalse();
    assertThat(context.getKadStoreManager().get(record.getId())).isNull();
  }
}
