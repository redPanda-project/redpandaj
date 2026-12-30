package im.redpanda.transport;

import static im.redpanda.transport.LinkTestNodes.await;
import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.ServerContext;
import im.redpanda.crypto.identity.Fingerprint;
import im.redpanda.identity.NodeId;
import im.redpanda.ops.Settings;
import im.redpanda.transport.LinkTestNodes.Node;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The addresses of protocol 24 in the peers file, across a restart. */
class LinksV24RestartTest {

  private final LinkTestNodes nodes = new LinkTestNodes();

  @TempDir Path saveDir;

  private String previousPeersDir;

  @BeforeEach
  void usePrivatePeersDir() {
    previousPeersDir = System.setProperty(Saver.PEERS_DIR_PROPERTY, saveDir.toString());
  }

  @AfterEach
  void tearDown() {
    nodes.close();
    if (previousPeersDir == null) {
      System.clearProperty(Saver.PEERS_DIR_PROPERTY);
    } else {
      System.setProperty(Saver.PEERS_DIR_PROPERTY, previousPeersDir);
    }
  }

  private static Fingerprint fingerprint(int fill) {
    byte[] bytes = new byte[Fingerprint.LENGTH];
    Arrays.fill(bytes, (byte) fill);
    return new Fingerprint(bytes);
  }

  private static Peer reached(String ip, int port, Fingerprint node) {
    Peer peer = new Peer(ip, port);
    peer.authenticatedV24(node, System.nanoTime());
    return peer;
  }

  private static List<String> saved() {
    return Saver.loadPeers().stream()
        .map(peer -> peer.ip + " " + peer.port + " " + peer.savedFingerprintV24)
        .toList();
  }

  private void writeFile(String json) throws IOException {
    Files.write(saveDir.resolve("peers.json"), json.getBytes(StandardCharsets.UTF_8));
  }

  private static ServerContext context(boolean protocol24) {
    ServerContext context = ServerContext.buildDefaultServerContext();
    context.setProtocol24(protocol24);
    return context;
  }

  @Test
  void aRestartedNodeDialsTheSavedAddressAndLinks() throws Exception {
    Node a = nodes.node();
    Node b = nodes.node();
    Peer dialled = a.dial(b);
    a.awaitDialed(dialled);
    await(() -> dialled.linkV24 != null && dialled.linkV24.isEstablished());
    Saver.savePeers(a.context.getPeerList());

    Node restarted = nodes.node();
    assertThat(Saver.restorePeers(restarted.context)).isEqualTo(1);
    Peer peer = restarted.context.getPeerList().snapshot().get(0);
    // what the file says is no proof
    assertThat(peer.nodeAtAddressV24(restarted.links.nanoTime())).isNull();
    assertThat(peer.wasLinkedV24Recently(restarted.links.nanoTime())).isFalse();
    assertThat(restarted.links.addresses().shareable("127.0.0.1", 10)).isEmpty();
    // and it stays in the file while it is not reached again
    Saver.savePeers(restarted.context.getPeerList());
    assertThat(saved()).containsExactly("127.0.0.1 " + b.port + " " + b.speaker.fingerprint());

    new OutboundHandler(restarted.context).runOnce();

    await(() -> restarted.links.isAliveTo(b.speaker.fingerprint()));
  }

  /** All nodes may restart at once, so the ones behind the addresses may take their time. */
  @Test
  void failedDialsDoNotRemoveASavedAddressForAnHour() {
    Node node = nodes.node();
    Peer keyed = new Peer("10.0.0.6", 1006);
    keyed.setNodeId(new NodeId());
    Saver.savePeers(List.of(reached("10.0.0.5", 1005, fingerprint(5)), keyed));
    Saver.restorePeers(node.context);
    PeerList list = node.context.getPeerList();
    assertThat(list.size()).isEqualTo(2);
    for (Peer peer : list.snapshot()) {
      peer.connectAble = -1; // it is not dialled, its dials have failed already
      peer.retries = 100;
    }
    OutboundHandler handler = new OutboundHandler(node.context);

    handler.runOnce();
    nodes.advance(Duration.ofMinutes(59));
    handler.runOnce();
    assertThat(list.size()).isEqualTo(2);

    nodes.advance(Duration.ofMinutes(2));
    handler.runOnce();
    assertThat(list.snapshot()).isEmpty();
  }

  @Test
  void anotherNodeBehindTheSavedAddressIsNotTakenForTheSavedOne() throws Exception {
    Node other = nodes.node();
    Fingerprint gone = fingerprint(7);
    Saver.savePeers(List.of(reached("127.0.0.1", other.port, gone)));

    Node restarted = nodes.node();
    Saver.restorePeers(restarted.context);
    Peer peer = restarted.context.getPeerList().snapshot().get(0);
    new OutboundHandler(restarted.context).runOnce();
    await(() -> restarted.links.isAliveTo(other.speaker.fingerprint()));

    assertThat(restarted.links.isAliveTo(gone)).isFalse();
    assertThat(peer.nodeAtAddressV24(restarted.links.nanoTime()))
        .isEqualTo(other.speaker.fingerprint());
    Saver.savePeers(restarted.context.getPeerList());
    assertThat(saved())
        .containsExactly("127.0.0.1 " + other.port + " " + other.speaker.fingerprint());
  }

  @Test
  void onlyAddressesReachedByTheNodeItselfAreSaved() {
    Peer named = new Peer("10.0.0.1", 1001);
    named.namedByV24 = fingerprint(1);
    Peer claimed = new Peer("10.0.0.2", 1002);
    claimed.claimedFingerprintV24 = fingerprint(2);
    claimed.claimOrderV24 = 1;
    Peer configured = new Peer("10.0.0.3", 1003);
    ServicePeerV24 service = new ServicePeerV24("10.0.0.4", fingerprint(4), reason -> {});
    service.authenticatedV24(fingerprint(4), System.nanoTime());
    // with a port it would be dialable, so that only its kind keeps it out
    service.port = 1004;
    Peer proven = reached("10.0.0.5", 1005, fingerprint(5));
    Peer keyed = new Peer("10.0.0.6", 1006);
    keyed.setNodeId(new NodeId());

    Saver.savePeers(List.of(named, claimed, configured, service, proven, keyed));

    assertThat(Saver.loadPeers()).extracting(peer -> peer.port).containsExactly(1006, 1005);
  }

  @Test
  void aDamagedEntryCostsOnlyItself() throws Exception {
    String good = "\"ip\":\"10.0.0.1\",\"port\":1001";
    String print = "\"fingerprint\":\"" + "A".repeat(43) + "=\"";
    writeFile(
        "{\"format\":\"redpanda-peers\",\"version\":2,\"peers\":["
            + "7,"
            + "{"
            + print
            + "},"
            + "{\"ip\":\"10.0.0.2\",\"port\":0,"
            + print
            + "},"
            + "{\"ip\":\"a.example\",\"port\":1003,"
            + print
            + "},"
            + "{\"ip\":\"10.0.0.4\",\"port\":1004,\"fingerprint\":\"AAAA\"},"
            + "{\"ip\":\"10.0.0.5\",\"port\":1005},"
            + "{"
            + good
            + ","
            + print
            + "}]}");

    assertThat(Saver.loadPeers()).extracting(peer -> peer.port).containsExactly(1001);
  }

  @Test
  void aVersion1FileIsReadAndWrittenAsVersion2() throws Exception {
    Peer keyed = new Peer("10.0.0.6", 1006);
    keyed.setNodeId(new NodeId());
    Saver.savePeers(List.of(keyed));
    Path file = saveDir.resolve("peers.json");
    writeFile(Files.readString(file).replace("\"version\":2", "\"version\":1"));
    ServerContext context = context(false);

    assertThat(Saver.restorePeers(context)).isEqualTo(1);
    Saver.savePeers(context.getPeerList());

    assertThat(Files.readString(file)).contains("\"version\":2");
    assertThat(Saver.loadPeers()).extracting(peer -> peer.port).containsExactly(1006);
  }

  @Test
  void withTheSwitchOffTheAddressesAreNotUsedButKept() {
    Saver.savePeers(List.of(reached("10.0.0.5", 1005, fingerprint(5))));
    ServerContext context = context(false);

    assertThat(Saver.restorePeers(context)).isZero();
    assertThat(context.getPeerList().size()).isZero();
    Saver.savePeers(context.getPeerList());

    assertThat(saved()).containsExactly("10.0.0.5 1005 " + fingerprint(5));
  }

  @Test
  void savedAddressesGoThroughTheRulesOfTheAddressBook() {
    Node node = nodes.node();
    Saver.savePeers(
        List.of(
            reached("127.0.0.1", node.port, fingerprint(1)),
            reached("0.0.0.0", 1002, fingerprint(2)),
            reached("2001:db8:0:0:0:0:0:1", 1003, fingerprint(3))));
    node.context.setPort(node.port);

    assertThat(Saver.restorePeers(node.context)).isEqualTo(1);
    assertThat(node.context.getPeerList().snapshot())
        .extracting(peer -> peer.ip)
        .containsExactly("2001:db8:0:0:0:0:0:1");
  }

  @Test
  void savedAddressesDoNotGrowTheListOverItsSize() {
    Node node = nodes.node();
    for (int i = 0; i < Settings.MAX_PEERLIST_SIZE; i++) {
      node.context.getPeerList().add(new Peer("10.1." + i / 250 + "." + (i % 250 + 1), 2000));
    }
    Saver.savePeers(List.of(reached("10.0.0.5", 1005, fingerprint(5))));

    assertThat(Saver.restorePeers(node.context)).isZero();
    assertThat(node.context.getPeerList().size()).isEqualTo(Settings.MAX_PEERLIST_SIZE);
  }
}
