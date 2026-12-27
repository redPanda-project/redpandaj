package im.redpanda;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.ServerContext;
import im.redpanda.ops.JobRegistry;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** What the start of a node with protocol 24 leaves out. */
class AppProtocol24Test {

  @Test
  void thereIsNoOwnGraphNodeAndNoJobForIt() throws Exception {
    ServerContext serverContext = ServerContext.buildDefaultServerContext();
    serverContext.setProtocol24(true);

    App.initServerNode(serverContext);
    App.startGraphJobs(serverContext);

    assertThat(serverContext.getNode()).isNull();
    assertThat(serverContext.getNodeStore().getNodeGraph().vertexSet()).isEmpty();
    var running = JobRegistry.class.getDeclaredField("runningJobs");
    running.setAccessible(true);
    assertThat((Map<?, ?>) running.get(serverContext.getJobRegistry())).isEmpty();
  }
}
