package im.redpanda.transport;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.NodePolicy;
import im.redpanda.core.Server;
import im.redpanda.core.ServerContext;
import im.redpanda.core.TestNodePolicies;
import im.redpanda.crypto.identity.TestSpeakers;
import im.redpanda.crypto.policy.MemoryPolicyStore;
import im.redpanda.crypto.policy.TestPolicies;
import im.redpanda.crypto.policy.TestRoots;
import java.io.IOException;
import java.net.SocketTimeoutException;
import java.nio.channels.SelectionKey;
import java.nio.channels.ServerSocketChannel;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/** The listening socket of a protocol-24 node whose identity comes late. */
class ListeningSocketV24Test {

  @RegisterExtension final ClosedHandlers handlers = new ClosedHandlers();

  private final LinkTestNodes nodes = new LinkTestNodes();

  private ConnectionHandler handler;

  @AfterEach
  void tearDown() throws Exception {
    for (SelectionKey key : handler.selector.keys()) {
      if (key.channel() instanceof ServerSocketChannel) {
        key.channel().close();
      }
    }
    Server.setShuttingDown(true);
    handler.selector.wakeup();
    handler.join(10_000);
    Server.setShuttingDown(false);
    nodes.close();
  }

  @Test
  void anEarlyClientWaitsAndIsServedOnceTheBundleExists() throws Exception {
    TestPolicies policies = new TestPolicies(TestRoots.TESTNET);
    NodePolicy policy = TestNodePolicies.of(policies.service(1, new MemoryPolicyStore()));
    ServerContext context = ServerContext.buildDefaultServerContext();
    context.setNodePolicy(policy);
    // the node built here reads the system clock
    nodes.speakers.now = System.currentTimeMillis() / 1000;
    TestSpeakers.Node own = nodes.speakers.node();
    TestSpeakers.Node caller = nodes.speakers.node();
    int port = start(context);

    try (LinkTestNodes.RawClient early = new LinkTestNodes.RawClient(port)) {
      // several ticks of the links without an identity: neither served nor closed
      early.socket.setSoTimeout(1_000);
      assertThat(early.closedByNode()).isFalse();
      assertThat(handler.whenServing()).isNotDone();

      context.setOwnIdentity(own.identity());
      handler.whenServing().get(10, TimeUnit.SECONDS);
      assertThat(context.getOwnNodeId()).isNotNull();

      early.socket.setSoTimeout(20_000);
      assertThat(handshakes(early, caller)).isTrue();
    }
  }

  @Test
  void aNodeWithoutACryptoPolicyServesItsSocketToo() throws Exception {
    ServerContext context = ServerContext.buildDefaultServerContext();
    nodes.speakers.now = System.currentTimeMillis() / 1000;
    context.setOwnIdentity(nodes.speakers.node().identity());
    int port = start(context);

    handler.whenServing().get(10, TimeUnit.SECONDS);
    try (LinkTestNodes.RawClient client = new LinkTestNodes.RawClient(port)) {
      client.socket.setSoTimeout(20_000);
      // without a policy it takes no link: the connection is accepted and closed
      assertThat(client.closedByNode()).isTrue();
    }
  }

  private int start(ServerContext context) throws IOException {
    context.setProtocol24(true);
    context.setSuiteRegistry(nodes.speakers.linkRegistry());
    handler = handlers.add(new ConnectionHandler(context, false));
    nodes.recordRestarts(handler);
    context.setConnectionHandler(handler);
    int port = handler.bind();
    context.setPort(port);
    handler.start();
    return port;
  }

  private boolean handshakes(LinkTestNodes.RawClient client, TestSpeakers.Node caller)
      throws Exception {
    try {
      return LinksV24WiringTest.awaitsPing(client, caller.speaker(), nodes.speakers);
    } catch (SocketTimeoutException e) {
      throw new IOException("no answer from the node", e);
    }
  }
}
