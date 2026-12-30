package im.redpanda.routing.graph;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.ServerContext;
import im.redpanda.identity.NodeId;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

/** Connection points of a node: access from several threads and an upper limit. */
class NodeConnectionPointsLimitTest {

  private static Node newNode() {
    return new Node(ServerContext.buildDefaultServerContext(), new NodeId());
  }

  private static List<String> ips(Node node) {
    return node.getConnectionPoints().stream().map(Node.ConnectionPoint::getIp).toList();
  }

  @Test
  void addingWhileAnotherThreadWalksTheListDoesNotFail() throws Exception {
    Node node = newNode();
    // enough entries that a walk takes a moment, and below the limit so adds keep happening
    for (int i = 0; i < Node.MAX_CONNECTION_POINTS / 2; i++) {
      node.addConnectionPoint("10.1.0." + i, 1000);
    }
    AtomicReference<Throwable> failure = new AtomicReference<>();
    long end = System.nanoTime() + 1_500_000_000L;
    Thread adder =
        new Thread(
            () -> {
              int n = 0;
              while (System.nanoTime() < end && failure.get() == null) {
                try {
                  node.addConnectionPoint("10.2." + (n % 200) + "." + (n % 250), 2000 + n % 5);
                  node.seen("10.3." + (n % 200) + ".1", 3000, true);
                  n++;
                } catch (Throwable e) {
                  failure.set(e);
                }
              }
            });
    Thread walker =
        new Thread(
            () -> {
              while (System.nanoTime() < end && failure.get() == null) {
                try {
                  node.incrRetry("10.1.0.1", 1000);
                  node.latestSeenConnectionPoint();
                  for (Node.ConnectionPoint point : node.getConnectionPoints()) {
                    point.getRetries();
                  }
                } catch (Throwable e) {
                  failure.set(e);
                }
              }
            });
    adder.start();
    walker.start();
    adder.join();
    walker.join();
    assertThat(failure.get()).isNull();
    assertThat(node.getConnectionPoints()).hasSizeLessThanOrEqualTo(Node.MAX_CONNECTION_POINTS);
  }

  @Test
  void addressesFromOtherPeersStopAtTheLimit() {
    Node node = newNode();
    for (int i = 0; i < Node.MAX_CONNECTION_POINTS * 3; i++) {
      node.addConnectionPoint("10.4.0." + i, 4000);
    }
    assertThat(node.getConnectionPoints()).hasSize(Node.MAX_CONNECTION_POINTS);
  }

  @Test
  void aConfirmedAddressIsNotPushedOutByAddressesFromOtherPeers() {
    Node node = newNode();
    node.seen("192.0.2.7", 9999, true); // we are connected there
    for (int i = 0; i < Node.MAX_CONNECTION_POINTS * 3; i++) {
      node.addConnectionPoint("10.5.0." + i, 5000);
    }
    assertThat(ips(node)).contains("192.0.2.7");
    assertThat(node.getConnectionPoints()).hasSize(Node.MAX_CONNECTION_POINTS);
  }

  @Test
  void aConnectedAddressAlwaysFindsRoomAndTakesTheSlotOfAnUnconfirmedOne() {
    Node node = newNode();
    for (int i = 0; i < Node.MAX_CONNECTION_POINTS; i++) {
      node.addConnectionPoint("10.6.0." + i, 6000);
    }
    node.seen("192.0.2.8", 9999, true);
    assertThat(ips(node)).contains("192.0.2.8");
    assertThat(node.getConnectionPoints()).hasSize(Node.MAX_CONNECTION_POINTS);
  }

  @Test
  void whenEveryAddressIsConfirmedAnOtherPeerAddsNothingButAConnectionStillDoes() {
    Node node = newNode();
    for (int i = 0; i < Node.MAX_CONNECTION_POINTS; i++) {
      node.seen("10.7.0." + i, 7000, true);
    }
    assertThat(node.addConnectionPoint("10.8.0.1", 8000)).isFalse();
    assertThat(ips(node)).doesNotContain("10.8.0.1");

    // the one with the most failed attempts goes
    node.incrRetry("10.7.0.3", 7000);
    node.incrRetry("10.7.0.3", 7000);
    node.seen("192.0.2.9", 9999, true);
    assertThat(ips(node)).contains("192.0.2.9").doesNotContain("10.7.0.3");
    assertThat(node.getConnectionPoints()).hasSize(Node.MAX_CONNECTION_POINTS);
  }

  @Test
  void aKnownAddressIsStillRefreshedWhenTheListIsFull() {
    Node node = newNode();
    for (int i = 0; i < Node.MAX_CONNECTION_POINTS; i++) {
      node.addConnectionPoint("10.9.0." + i, 9000);
    }
    assertThat(node.addConnectionPoint("10.9.0.0", 9000)).isFalse(); // known, not an error
    node.seen("10.9.0.0", 9000, true);
    assertThat(node.getConnectionPoints()).hasSize(Node.MAX_CONNECTION_POINTS);
  }

  /**
   * A stored node of an older version may hold more points than the limit; it loads as before and
   * gives up unconfirmed points only when another one is added.
   */
  @Test
  void aStoredNodeWithMoreThanTheLimitStillLoadsAndKeepsItsAddresses() throws Exception {
    Node node = newNode();
    for (int i = 0; i < Node.MAX_CONNECTION_POINTS; i++) {
      node.seen("10.10.0." + i, 1000, true);
    }
    com.google.gson.JsonObject json = NodeCodec.nodeToJson(node);
    com.google.gson.JsonArray points = json.getAsJsonArray("connectionPoints");
    for (int i = 0; i < 10; i++) {
      com.google.gson.JsonObject extra = new com.google.gson.JsonObject();
      extra.addProperty("ip", "10.11.0." + i);
      extra.addProperty("port", 1000);
      extra.addProperty("lastSeen", 1L);
      extra.addProperty("retries", 0);
      points.add(extra);
    }

    Node loaded = NodeCodec.nodeFromJson(json);

    assertThat(loaded.getConnectionPoints()).hasSize(Node.MAX_CONNECTION_POINTS + 10);
    assertThat(loaded.addConnectionPoint("10.12.0.1", 1000)).isFalse();
    assertThat(NodeCodec.nodeToJson(loaded).getAsJsonArray("connectionPoints"))
        .hasSize(Node.MAX_CONNECTION_POINTS);
    assertThat(ips(loaded)).allMatch(ip -> ip.startsWith("10.10."));
  }
}
