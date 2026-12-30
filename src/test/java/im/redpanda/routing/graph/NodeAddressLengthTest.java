package im.redpanda.routing.graph;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.gson.JsonObject;
import im.redpanda.core.ServerContext;
import im.redpanda.identity.NodeId;
import im.redpanda.identity.crypt.Utils;
import java.util.List;
import org.junit.jupiter.api.Test;

/** An address longer than any real one is neither taken, loaded nor believed. */
class NodeAddressLengthTest {

  /** IPv6 with an embedded IPv4 address and the longest interface name as zone. */
  private static final String LONGEST_REAL =
      "[ffff:ffff:ffff:ffff:ffff:ffff:255.255.255.255%enx0123456789ab]";

  private static Node newNode() {
    return new Node(ServerContext.buildDefaultServerContext(), new NodeId());
  }

  private static List<String> ips(Node node) {
    return node.getConnectionPoints().stream().map(Node.ConnectionPoint::getIp).toList();
  }

  @Test
  void theLongestRealAddressFits() {
    Node node = newNode();
    assertThat(node.addConnectionPoint(LONGEST_REAL, 1000)).isTrue();
    assertThat(node.addConnectionPoint("a".repeat(64), 1000)).isTrue();
    assertThat(Utils.isPlausibleAdvertisedAddress("2001:" + "0".repeat(59), 1000, "192.0.2.1"))
        .isTrue();
  }

  @Test
  void aLongerAddressIsNotTaken() {
    Node node = newNode();
    String tooLong = "a".repeat(65);

    assertThat(node.addConnectionPoint(tooLong, 1000)).isFalse();
    node.seen(tooLong, 1000, false);
    node.seen(tooLong, 1001, true);

    assertThat(ips(node)).isEmpty();
    assertThat(Utils.isPlausibleAdvertisedAddress("2001:" + "0".repeat(60), 1000, "192.0.2.1"))
        .isFalse();
  }

  @Test
  void aStoredLongerAddressIsDroppedAndTheNodeStays() throws Exception {
    Node node = newNode();
    node.addConnectionPoint("10.0.0.1", 1000);
    node.addConnectionPoint("10.0.0.2", 1000);
    JsonObject json = NodeCodec.nodeToJson(node);
    json.getAsJsonArray("connectionPoints")
        .get(0)
        .getAsJsonObject()
        .addProperty("ip", "a".repeat(100_005));

    Node loaded = NodeCodec.nodeFromJson(json);

    assertThat(loaded.getNodeId()).isEqualTo(node.getNodeId());
    assertThat(ips(loaded)).containsExactly("10.0.0.2");
  }
}
