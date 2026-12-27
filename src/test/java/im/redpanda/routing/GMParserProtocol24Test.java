package im.redpanda.routing;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.ServerContext;
import im.redpanda.identity.NodeId;
import org.junit.jupiter.api.Test;

/** Garlic messages on a node with protocol 24, which has no node graph. */
class GMParserProtocol24Test {

  @Test
  void aMessageForANodeWithoutALinkIsDroppedAndCounted() {
    ServerContext serverContext = ServerContext.buildDefaultServerContext();
    serverContext.setProtocol24(true);
    GarlicMessage message = new GarlicMessage(serverContext, NodeId.generateWithSimpleKey());
    message.addGMContent(new GMAck(1));
    long before = GMParser.droppedNotConnected();

    GMParser.parse(serverContext, message.getContent());

    assertThat(GMParser.droppedNotConnected()).isEqualTo(before + 1);
  }
}
