package im.redpanda.core;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.identity.NodeId;
import im.redpanda.ops.Job;
import im.redpanda.ops.JobRegistry;
import im.redpanda.routing.graph.Node;
import im.redpanda.routing.graph.NodeEdge;
import im.redpanda.transport.Peer;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.jgrapht.graph.DefaultDirectedWeightedGraph;
import org.junit.jupiter.api.Test;

/**
 * A node with protocol 24 measures no paths. What rates nodes by those measurements must then leave
 * them as they are, however long it runs.
 */
class Protocol24NodeRatingTest {

  private static final int TICKS = 200;

  @Test
  @SuppressWarnings("unchecked")
  void nodesWithoutMeasurementsKeepTheirPlaceAndRating() throws Exception {
    ServerContext serverContext = ServerContext.buildDefaultServerContext();
    serverContext.setProtocol24(true);
    DefaultDirectedWeightedGraph<Node, NodeEdge> graph =
        serverContext.getNodeStore().getNodeGraph();
    Node own = new Node(serverContext, serverContext.getNodeId());
    serverContext.setNode(own);
    graph.addVertex(own);
    // a graph as protocol 23 may leave it: no link of these nodes counts as good
    List<Node> nodes = new ArrayList<>();
    for (int i = 0; i < 6; i++) {
      Node node = new Node(serverContext, NodeId.generateWithSimpleKey());
      graph.addVertex(node);
      nodes.add(node);
    }
    for (Node from : nodes) {
      for (Node to : nodes) {
        if (from != to) {
          graph.setEdgeWeight(graph.addEdge(from, to), 100);
        }
      }
    }
    Peer peer = new Peer("127.0.0.1", 1, nodes.getFirst().getNodeId());
    peer.setNode(nodes.getFirst());
    int priority = peer.getPriority();
    int score = nodes.getFirst().getScore();

    Server.startNetworkJobs(serverContext);
    var running = JobRegistry.class.getDeclaredField("runningJobs");
    running.setAccessible(true);
    List<Job> jobs =
        List.copyOf(((Map<Integer, Job>) running.get(serverContext.getJobRegistry())).values());
    try {
      for (int tick = 0; tick < TICKS; tick++) {
        jobs.forEach(Job::run);
      }
    } finally {
      jobs.forEach(Job::done);
    }

    assertThat(graph.vertexSet()).containsAll(nodes);
    assertThat(nodes).noneMatch(Node::isBlacklisted);
    assertThat(nodes)
        .allMatch(node -> node.getGmTestsFailed() == 0 && node.getGmTestsSuccessful() == 0);
    assertThat(peer.getPriority()).isEqualTo(priority);
    assertThat(nodes.getFirst().getScore()).isEqualTo(score);
  }
}
