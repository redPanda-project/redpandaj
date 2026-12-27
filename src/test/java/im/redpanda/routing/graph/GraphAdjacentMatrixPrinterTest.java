package im.redpanda.routing.graph;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.identity.NodeId;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import org.jgrapht.graph.DefaultDirectedWeightedGraph;
import org.junit.jupiter.api.Test;

class GraphAdjacentMatrixPrinterTest {

  private static Node node() {
    return new Node(new NodeId(), 0, new ArrayList<>(), 0, 0, 0);
  }

  private static void edge(
      DefaultDirectedWeightedGraph<Node, NodeEdge> g, Node from, Node to, double weight) {
    g.setEdgeWeight(g.addEdge(from, to), weight);
  }

  private static final String RED = GraphAdjacentMatrixPrinter.ANSI_RED;
  private static final String GREEN = GraphAdjacentMatrixPrinter.ANSI_GREEN;
  private static final String RESET = GraphAdjacentMatrixPrinter.ANSI_RESET;
  private static final String BAD = RED + "15" + RESET;

  private static String print(DefaultDirectedWeightedGraph<Node, NodeEdge> graph) {
    PrintStream original = System.out;
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    System.setOut(new PrintStream(out, true, StandardCharsets.UTF_8));
    try {
      GraphAdjacentMatrixPrinter.printGraph(graph);
    } finally {
      System.setOut(original);
    }
    return out.toString(StandardCharsets.UTF_8);
  }

  /** Rows are the source node, columns the target node, both in the order they were added. */
  @Test
  void printsTheAdjacencyMatrixWithColouredWeights() {
    DefaultDirectedWeightedGraph<Node, NodeEdge> graph =
        new DefaultDirectedWeightedGraph<>(NodeEdge.class);
    Node a = node();
    Node b = node();
    Node c = node();
    Node d = node();
    for (Node n : new Node[] {a, b, c, d}) {
      graph.addVertex(n);
    }
    edge(graph, a, b, 0.5);
    edge(graph, a, c, 1);
    edge(graph, a, d, 2.5);
    edge(graph, b, a, 3);
    edge(graph, b, c, 13);
    edge(graph, b, d, 13.5);
    edge(graph, c, c, 5);
    edge(graph, c, d, 0);
    edge(graph, d, a, -1);
    edge(graph, d, b, 12.5);

    String nl = System.lineSeparator();
    assertThat(print(graph))
        .isEqualTo(
            String.join(",", BAD, BAD, GREEN + "1" + RESET, GREEN + "2" + RESET)
                + "\n"
                + String.join(",", "3", BAD, "13", RED + "14" + RESET)
                + "\n"
                + String.join(",", BAD, BAD, "5", BAD)
                + "\n"
                + String.join(",", BAD, "12", BAD, BAD)
                + "\n"
                + nl);
  }

  @Test
  void printsWeightsThatAreNoFiniteNumber() {
    DefaultDirectedWeightedGraph<Node, NodeEdge> graph =
        new DefaultDirectedWeightedGraph<>(NodeEdge.class);
    Node a = node();
    Node b = node();
    graph.addVertex(a);
    graph.addVertex(b);
    edge(graph, a, a, Double.NaN);
    edge(graph, a, b, Double.POSITIVE_INFINITY);
    edge(graph, b, a, Double.NEGATIVE_INFINITY);

    assertThat(print(graph))
        .isEqualTo(
            String.join(",", "NaN", RED + "\u221E" + RESET)
                + "\n"
                + String.join(",", BAD, BAD)
                + "\n"
                + System.lineSeparator());
  }

  @Test
  void printsOneMissingValueForASingleNodeWithoutAnEdge() {
    DefaultDirectedWeightedGraph<Node, NodeEdge> graph =
        new DefaultDirectedWeightedGraph<>(NodeEdge.class);
    graph.addVertex(node());

    assertThat(print(graph)).isEqualTo(BAD + "\n" + System.lineSeparator());
  }

  @Test
  void printsOneMissingValueForAnEmptyGraph() {
    assertThat(print(new DefaultDirectedWeightedGraph<>(NodeEdge.class)))
        .isEqualTo(BAD + "\n" + System.lineSeparator());
  }
}
