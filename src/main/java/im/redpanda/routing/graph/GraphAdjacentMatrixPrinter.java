package im.redpanda.routing.graph;

import java.text.DecimalFormat;
import java.util.StringJoiner;
import org.jetbrains.annotations.NotNull;
import org.jgrapht.graph.DefaultDirectedWeightedGraph;

public class GraphAdjacentMatrixPrinter {

  public static final String ANSI_RESET = "\u001B[0m";
  public static final String ANSI_RED = "\u001B[31m";
  public static final String ANSI_GREEN = "\u001B[32m";
  public static final String defaultBadValue = ANSI_RED + "15" + ANSI_RESET;

  public static void printGraph(DefaultDirectedWeightedGraph<Node, NodeEdge> nodeGraph) {
    System.out.println(formatMatrix(nodeGraph));
  }

  /** One row per source node, one column per target node, both in the order of the vertex set. */
  @NotNull
  private static String formatMatrix(DefaultDirectedWeightedGraph<Node, NodeEdge> nodeGraph) {
    if (nodeGraph.vertexSet().isEmpty()) {
      return defaultBadValue + "\n";
    }
    DecimalFormat decimalFormat = new DecimalFormat("#");
    StringBuilder matrix = new StringBuilder();
    for (Node from : nodeGraph.vertexSet()) {
      StringJoiner row = new StringJoiner(",", "", "\n");
      for (Node to : nodeGraph.vertexSet()) {
        NodeEdge edge = nodeGraph.getEdge(from, to);
        double weight = edge == null ? 0 : nodeGraph.getEdgeWeight(edge);
        row.add(formatValue(weight, decimalFormat));
      }
      matrix.append(row);
    }
    return matrix.toString();
  }

  private static String formatValue(double weight, DecimalFormat decimalFormat) {
    if (weight < 1) {
      return defaultBadValue;
    }
    if (weight > 13) {
      return ANSI_RED + decimalFormat.format(weight) + ANSI_RESET;
    }
    if (weight < 3) {
      return ANSI_GREEN + decimalFormat.format(weight) + ANSI_RESET;
    }
    return decimalFormat.format(weight);
  }
}
