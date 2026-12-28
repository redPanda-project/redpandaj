package im.redpanda.routing;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.Command;
import im.redpanda.core.ServerContext;
import im.redpanda.identity.NodeId;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/** The old garlic message format, which a node with protocol 24 does not accept or pass on. */
class GMParserProtocol24Test {

  private static ServerContext node(boolean protocol24) {
    ServerContext serverContext = ServerContext.buildDefaultServerContext();
    serverContext.setProtocol24(protocol24);
    return serverContext;
  }

  private static byte[] messageFor(ServerContext serverContext, NodeId target, int ackId) {
    GarlicMessage message = new GarlicMessage(serverContext, target);
    message.addGMContent(new GMAck(ackId));
    return message.getContent();
  }

  @Test
  void aMessageForALinkedNodeIsNotForwarded() {
    ServerContext serverContext = node(true);
    NodeId target = NodeId.generateWithSimpleKey();
    List<Byte> sent = new CopyOnWriteArrayList<>();
    serverContext.getPeerList().add(new NodePeerV24(target, sent));
    byte[] content = messageFor(serverContext, target, 1);

    assertThat(GMParser.isValidFrame(serverContext, content)).isFalse();
    assertThat(GMParser.parse(serverContext, content)).isNull();

    assertThat(sent).isEmpty();
  }

  @Test
  void withProtocol23AMessageForALinkedNodeIsForwarded() {
    ServerContext serverContext = node(false);
    NodeId target = NodeId.generateWithSimpleKey();
    List<Byte> sent = new CopyOnWriteArrayList<>();
    serverContext
        .getPeerList()
        .add(
            new NodePeerV24(target, sent) {
              @Override
              public boolean enqueueForwarded(byte command, byte[] payload) {
                return sent.add(command);
              }
            });
    byte[] content = messageFor(serverContext, target, 1);

    assertThat(GMParser.isValidFrame(serverContext, content)).isTrue();
    assertThat(GMParser.parse(serverContext, content)).isNotNull();

    assertThat(sent).containsExactly(Command.FLASCHENPOST_PUT);
  }

  @Test
  void aMessageForThisNodeIsNotOpened() {
    assertThat(acknowledgementsFromAMessageToTheNodeItself(true)).isZero();
  }

  @Test
  void withProtocol23AMessageForThisNodeIsOpened() {
    assertThat(acknowledgementsFromAMessageToTheNodeItself(false)).isEqualTo(1);
  }

  private static int acknowledgementsFromAMessageToTheNodeItself(boolean protocol24) {
    ServerContext serverContext = node(protocol24);
    AtomicInteger acknowledged = new AtomicInteger();
    PeerPerformanceTestGarlicMessageJob job =
        new PeerPerformanceTestGarlicMessageJob(serverContext) {
          @Override
          public void success() {
            acknowledged.incrementAndGet();
          }
        };
    int ackId = 434343;
    serverContext.getJobRegistry().register(ackId, job);

    GMParser.parse(serverContext, messageFor(serverContext, serverContext.getNodeId(), ackId));

    return acknowledged.get();
  }
}
