package im.redpanda.routing.graph;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import im.redpanda.core.ServerContext;
import im.redpanda.identity.NodeId;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Which connection points of a node were reached by us, and what follows from that. */
class NodeConnectionPointsConfirmedTest {

  private static Node newNode() {
    return new Node(ServerContext.buildDefaultServerContext(), new NodeId());
  }

  private static List<String> ips(Node node) {
    return node.getConnectionPoints().stream().map(Node.ConnectionPoint::getIp).toList();
  }

  private static void age(Node node, String ip, long ageMs) {
    for (Node.ConnectionPoint point : node.getConnectionPoints()) {
      if (point.getIp().equals(ip)) {
        point.setLastSeen(System.currentTimeMillis() - ageMs);
      }
    }
  }

  /** An address we reached ourselves. */
  private static void reach(Node node, String ip, long ageMs) {
    node.seen(ip, 1000, true);
    age(node, ip, ageMs);
  }

  private static JsonObject pointJson(JsonObject node, String ip) {
    for (JsonElement element : node.getAsJsonArray("connectionPoints")) {
      if (element.getAsJsonObject().get("ip").getAsString().equals(ip)) {
        return element.getAsJsonObject();
      }
    }
    throw new IllegalStateException("no connection point for " + ip);
  }

  private static Node reload(JsonObject json) throws Exception {
    return NodeCodec.nodeFromJson(JsonParser.parseString(json.toString()).getAsJsonObject());
  }

  @Test
  void theLatestConfirmedPointWinsOverOlderAndOverAnnouncedOnes() {
    Node node = newNode();
    reach(node, "192.0.2.1", 60_000);
    reach(node, "192.0.2.2", 30_000);
    node.addConnectionPoint("10.0.0.1", 1000); // announced just now
    List<String> before = ips(node);

    assertThat(node.latestSeenConnectionPoint().getIp()).isEqualTo("192.0.2.2");
    assertThat(ips(node)).as("the list keeps its order").isEqualTo(before);
  }

  @Test
  void withoutAConfirmedPointTheLatestSeenWins() {
    Node node = newNode();
    node.addConnectionPoint("10.0.0.1", 1000);
    node.addConnectionPoint("10.0.0.2", 1000);
    age(node, "10.0.0.1", 60_000);

    assertThat(node.latestSeenConnectionPoint().getIp()).isEqualTo("10.0.0.2");
  }

  @Test
  void savingAndLoadingKeepsWhichPointsAreConfirmed() throws Exception {
    Node node = newNode();
    reach(node, "192.0.2.1", 60_000);
    node.addConnectionPoint("10.0.0.1", 1000);

    JsonObject json = NodeCodec.nodeToJson(node);
    assertThat(pointJson(json, "192.0.2.1").get("confirmed").getAsBoolean()).isTrue();
    assertThat(pointJson(json, "10.0.0.1").get("confirmed").getAsBoolean()).isFalse();

    Node loaded = reload(json);
    assertThat(loaded.latestSeenConnectionPoint().getIp()).isEqualTo("192.0.2.1");
    assertThat(NodeCodec.nodeToJson(loaded)).isEqualTo(json);
  }

  @Test
  void aStoredPointWithoutABooleanMarkLoadsAsUnconfirmed() throws Exception {
    Node node = newNode();
    reach(node, "192.0.2.1", 60_000);
    reach(node, "192.0.2.2", 60_000);
    reach(node, "192.0.2.3", 60_000);
    JsonObject json = NodeCodec.nodeToJson(node);
    pointJson(json, "192.0.2.1").remove("confirmed"); // written by an older version
    pointJson(json, "192.0.2.2").addProperty("confirmed", "true");
    pointJson(json, "192.0.2.3").add("confirmed", new JsonArray());

    JsonObject again = NodeCodec.nodeToJson(reload(json));

    for (String ip : List.of("192.0.2.1", "192.0.2.2", "192.0.2.3")) {
      assertThat(pointJson(again, ip).get("confirmed").getAsBoolean()).as(ip).isFalse();
    }
  }

  @Test
  void aPointThatWasOnlySightedIsNotConfirmed() {
    Node node = newNode();
    node.seen("10.0.0.1", 1000, false);

    assertThat(pointJson(NodeCodec.nodeToJson(node), "10.0.0.1").get("confirmed").getAsBoolean())
        .isFalse();
  }

  @Test
  void aSightedPointOnlyTakesTheSlotOfAnUnconfirmedOne() {
    Node node = newNode();
    for (int i = 0; i < Node.MAX_CONNECTION_POINTS - 1; i++) {
      reach(node, "192.0.2." + i, 60_000);
    }
    node.addConnectionPoint("10.0.0.1", 1000);

    node.seen("10.0.0.2", 1000, false);
    assertThat(ips(node)).contains("10.0.0.2").doesNotContain("10.0.0.1");

    reach(node, "10.0.0.2", 0);
    node.seen("10.0.0.3", 1000, false);
    assertThat(ips(node)).hasSize(Node.MAX_CONNECTION_POINTS).doesNotContain("10.0.0.3");
  }

  @Test
  void aListLongerThanTheLimitShrinksToItWhenAPointIsAdded() throws Exception {
    Node node = newNode();
    node.addConnectionPoint("10.0.0.0", 1000);
    JsonObject json = NodeCodec.nodeToJson(node);
    for (int i = 1; i < Node.MAX_CONNECTION_POINTS + 10; i++) {
      JsonObject extra = pointJson(json, "10.0.0.0").deepCopy();
      extra.addProperty("ip", "10.0.0." + i);
      json.getAsJsonArray("connectionPoints").add(extra);
    }
    Node loaded = reload(json);

    assertThat(loaded.addConnectionPoint("10.1.0.1", 1000)).isTrue();

    assertThat(ips(loaded)).hasSize(Node.MAX_CONNECTION_POINTS).contains("10.1.0.1");
  }

  @Test
  void aSightedPointWinsOverALaterAnnouncedOne() {
    Node node = newNode();
    node.seen("198.51.100.7", 1000, false);
    age(node, "198.51.100.7", 60_000);
    node.addConnectionPoint("203.0.113.99", 1000);

    assertThat(node.latestSeenConnectionPoint().getIp()).isEqualTo("198.51.100.7");
  }

  @Test
  void announcedAddressesNeverPushOutASightedOne() {
    Node node = newNode();
    node.seen("198.51.100.7", 1000, false);
    age(node, "198.51.100.7", 60_000);
    for (int i = 0; i < Node.MAX_CONNECTION_POINTS * 3; i++) {
      node.addConnectionPoint("10.0.0." + i, 1000);
    }

    assertThat(ips(node)).hasSize(Node.MAX_CONNECTION_POINTS).contains("198.51.100.7");
  }

  @Test
  void anAnnouncedAddressIsNotTakenWhenEveryPointIsSighted() {
    Node node = newNode();
    for (int i = 0; i < Node.MAX_CONNECTION_POINTS; i++) {
      node.seen("198.51.100." + i, 1000, false);
    }

    assertThat(node.addConnectionPoint("203.0.113.99", 1000)).isFalse();
    assertThat(ips(node)).doesNotContain("203.0.113.99");
  }

  @Test
  void aConfirmedPointThatKeepsFailingStandsBehindASightedOne() {
    Node node = newNode();
    reach(node, "192.0.2.1", 0);
    node.seen("198.51.100.7", 1000, false);
    age(node, "198.51.100.7", 60_000);
    node.addConnectionPoint("203.0.113.99", 1000);

    node.incrRetry("192.0.2.1", 1000);
    node.incrRetry("192.0.2.1", 1000);
    assertThat(node.latestSeenConnectionPoint().getIp()).isEqualTo("192.0.2.1");
    node.incrRetry("192.0.2.1", 1000);
    assertThat(node.latestSeenConnectionPoint().getIp()).isEqualTo("198.51.100.7");

    node.seen("192.0.2.1", 1000, true);
    assertThat(node.latestSeenConnectionPoint().getIp()).isEqualTo("192.0.2.1");
  }
}
