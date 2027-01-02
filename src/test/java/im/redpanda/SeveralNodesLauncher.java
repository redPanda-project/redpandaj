package im.redpanda;

import im.redpanda.core.ServerContext;
import im.redpanda.ops.Settings;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.stream.Collectors;

/**
 * Child-JVM entry point for {@code SeveralNodesE2EIT}: starts the nodes as {@link App#main} does,
 * and answers {@code peers} on stdin with a line per node: {@code NODE_PEERS <own id>} and the ids
 * of the nodes it is connected with.
 */
public final class SeveralNodesLauncher {

  private SeveralNodesLauncher() {}

  public static void main(String[] args) throws IOException {
    ServerContext first = App.startNodes(Settings.NODES);
    BufferedReader in =
        new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
    for (String line = in.readLine(); line != null; line = in.readLine()) {
      if (line.equals("peers")) {
        for (ServerContext node : first.getGroup().startedNodes()) {
          System.out.println(peers(node));
        }
      }
    }
  }

  private static String peers(ServerContext node) {
    return node.getPeerList().snapshot().stream()
        .filter(peer -> peer.isConnected() && peer.getKademliaId() != null)
        .map(peer -> " " + peer.getKademliaId())
        .collect(Collectors.joining("", "NODE_PEERS " + node.getOwnNodeId(), ""));
  }
}
