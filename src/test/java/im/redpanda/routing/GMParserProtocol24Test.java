package im.redpanda.routing;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.ServerContext;
import im.redpanda.dht.KadContent;
import im.redpanda.dht.nodeinfo.GMEntryPointModel;
import im.redpanda.dht.nodeinfo.NodeInfoModel;
import im.redpanda.identity.NodeId;
import im.redpanda.routing.graph.Node;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.Test;

/** Garlic messages on a node with protocol 24, which has no node graph. */
class GMParserProtocol24Test {

  @Test
  void aMessageForANodeWithoutALinkIsDroppedAndCounted() {
    ServerContext serverContext = ServerContext.buildDefaultServerContext();
    serverContext.setProtocol24(true);
    NodeId target = NodeId.generateWithSimpleKey();
    List<Byte> sent = new CopyOnWriteArrayList<>();
    NodePeerV24 neighbour = new NodePeerV24(NodeId.generateWithSimpleKey(), sent);
    serverContext.getPeerList().add(neighbour);
    // protocol 23 would follow the entry point of the target's record to that neighbour
    new Node(serverContext, target);
    NodeInfoModel record = new NodeInfoModel();
    record.addEntryPoint(new GMEntryPointModel(neighbour.getNodeId()));
    KadContent content =
        new KadContent(new byte[0], record.export().getBytes(StandardCharsets.UTF_8));
    content.setId(KadContent.createKademliaId(target));
    serverContext.getKadStoreManager().put(content);
    GarlicMessage message = new GarlicMessage(serverContext, target);
    message.addGMContent(new GMAck(1));
    long before = RoutingDrops.GARLIC_NOT_CONNECTED.count();

    GMParser.parse(serverContext, message.getContent());

    assertThat(sent).isEmpty();
    assertThat(RoutingDrops.GARLIC_NOT_CONNECTED.count()).isEqualTo(before + 1);
  }
}
