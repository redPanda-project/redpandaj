package im.redpanda.golden;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.ByteString;
import im.redpanda.core.Command;
import im.redpanda.core.ServerContext;
import im.redpanda.identity.KademliaId;
import im.redpanda.proto.NodeIdProto;
import im.redpanda.proto.PeerInfoProto;
import im.redpanda.proto.SendPeerList;
import im.redpanda.routing.graph.NodeStore;
import im.redpanda.transport.InboundCommandProcessor;
import im.redpanda.transport.Peer;
import java.io.IOException;
import java.nio.ByteBuffer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;

/**
 * Golden bytes of the peer-list gossip (wire commands 7 REQUEST_PEERLIST and 8 SEND_PEERLIST): for
 * every peer with a known identity the answer carries the 64-byte public export as {@code node_id}
 * and, separately, the raw 32-byte X25519 public key as {@code encryption_public_key} — light
 * clients pick their garlic hops from that field, so it must stay the encryption key and nothing
 * else (in particular not the Ed25519 verify key, which has the same length).
 *
 * <p>Production API used: {@code new InboundCommandProcessor(ServerContext)}, {@code
 * parseCommand(byte, ByteBuffer, Peer)}, {@code new Peer(String, int)}, {@code new Peer(String,
 * int, NodeId)}, {@code ServerContext.getPeerList().add / get / size}, {@code Peer.getNodeId /
 * getIp / getPort}, {@code NodeId.exportPublic / hasPrivate}, {@code
 * NodeStore.buildWithMemoryCacheOnly / close}, the protobuf messages {@code SendPeerList}, {@code
 * PeerInfoProto}, {@code NodeIdProto}, plus the peer plumbing of {@link Fixtures}.
 */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class PeerListGoldenTest {

  private static final GoldenFile GOLDEN = GoldenFile.open("peer-list");

  // public (documentation) addresses: the gossip filter drops local addresses for remote peers
  private static final String BOB_IP = "203.0.113.7";
  private static final String CAROL_IP = "198.51.100.23";
  private static final String ANONYMOUS_IP = "192.0.2.99";

  @AfterAll
  static void save() throws IOException {
    GOLDEN.save();
  }

  private static PeerInfoProto entry(String ip, int port, String name) {
    return PeerInfoProto.newBuilder()
        .setIp(ip)
        .setPort(port)
        .setNodeId(
            NodeIdProto.newBuilder()
                .setPublicKeyBytes(ByteString.copyFrom(Fixtures.publicExport(name))))
        .setEncryptionPublicKey(ByteString.copyFrom(Fixtures.x25519Public(name)))
        .build();
  }

  /** The answer the reference expects for the peer list of {@link #theAnswer()}. */
  private static byte[] referenceAnswer() {
    return SendPeerList.newBuilder()
        .addPeers(entry(BOB_IP, 59558, "bob"))
        .addPeers(entry(CAROL_IP, 59559, "carol"))
        .addPeers(PeerInfoProto.newBuilder().setIp(ANONYMOUS_IP).setPort(59560))
        .build()
        .toByteArray();
  }

  /** alice knows bob and carol with their identities and one peer without; a client asks. */
  private static byte[] theAnswer() {
    ServerContext alice = Fixtures.context("alice");
    alice.getPeerList().add(new Peer(BOB_IP, 59558, Fixtures.publicIdentity("bob")));
    alice.getPeerList().add(new Peer(CAROL_IP, 59559, Fixtures.publicIdentity("carol")));
    alice.getPeerList().add(new Peer(ANONYMOUS_IP, 59560));
    Peer requester = Fixtures.client(9801);

    int consumed =
        new InboundCommandProcessor(alice)
            .parseCommand(Command.REQUEST_PEERLIST, ByteBuffer.allocate(0), requester);

    assertThat(consumed).isEqualTo(1);
    return Fixtures.takeFrame(requester, Command.SEND_PEERLIST);
  }

  @Test
  @Order(1)
  void theAnswerCarriesThePublicExportAndTheX25519KeyOfEveryKnownPeer() throws Exception {
    byte[] answer = theAnswer();

    GOLDEN.bytes("answer", answer);
    SendPeerList list = SendPeerList.parseFrom(answer);
    assertThat(list.getPeersCount()).isEqualTo(3);
    String[] names = {"bob", "carol"};
    for (int i = 0; i < names.length; i++) {
      PeerInfoProto peer = list.getPeers(i);
      assertThat(peer.getNodeId().getPublicKeyBytes().toByteArray())
          .as("node id of %s", names[i])
          .isEqualTo(Fixtures.publicExport(names[i]));
      assertThat(peer.getEncryptionPublicKey().toByteArray())
          .as("encryption key of %s", names[i])
          .isEqualTo(Fixtures.x25519Public(names[i]))
          .isNotEqualTo(Fixtures.verifyKey(names[i]));
    }
    assertThat(list.getPeers(2).hasNodeId()).isFalse();
    assertThat(list.getPeers(2).getEncryptionPublicKey().isEmpty()).isTrue();
    // nothing else is in the message: it is exactly what an independent sender would encode
    assertThat(answer).isEqualTo(referenceAnswer());
  }

  /** Receive direction: a checked-in peer list is accepted and yields the identities it names. */
  @Test
  @Order(2)
  void aCheckedInPeerListIsAcceptedWithTheNodeIdsItCarries() {
    byte[] answer = GOLDEN.input("answer", PeerListGoldenTest::referenceAnswer);
    ServerContext dave = Fixtures.context("dave");
    NodeStore nodeStore = NodeStore.buildWithMemoryCacheOnly(dave);
    dave.setNodeStore(nodeStore);
    try {
      // the sender is a remote peer, as the three advertised addresses are
      Peer sender = new Peer("203.0.113.1", 59558);
      ByteBuffer frame = ByteBuffer.allocate(4 + answer.length).putInt(answer.length).put(answer);
      frame.flip();

      int consumed =
          new InboundCommandProcessor(dave).parseCommand(Command.SEND_PEERLIST, frame, sender);

      assertThat(consumed).isEqualTo(1 + 4 + answer.length);
      assertThat(dave.getPeerList().size()).isEqualTo(3);
      String[] names = {"bob", "carol"};
      String[] ips = {BOB_IP, CAROL_IP};
      for (int i = 0; i < names.length; i++) {
        Peer peer = dave.getPeerList().get(new KademliaId(Fixtures.kademliaId(names[i])));
        assertThat(peer).as(names[i]).isNotNull();
        assertThat(peer.getIp()).isEqualTo(ips[i]);
        assertThat(peer.getPort()).isEqualTo(59558 + i);
        assertThat(peer.getNodeId().exportPublic()).isEqualTo(Fixtures.publicExport(names[i]));
        assertThat(peer.getNodeId().hasPrivate()).isFalse();
      }
    } finally {
      nodeStore.close();
    }
  }

  /**
   * The receiver takes the identity from {@code node_id} alone: an entry whose {@code node_id} is
   * not a valid 64-byte public export is skipped, the rest of the list is still read.
   */
  @Test
  @Order(3)
  void anEntryWithAMalformedNodeIdIsSkipped() {
    byte[] list =
        SendPeerList.newBuilder()
            .addPeers(
                PeerInfoProto.newBuilder()
                    .setIp(BOB_IP)
                    .setPort(59558)
                    .setNodeId(
                        NodeIdProto.newBuilder()
                            .setPublicKeyBytes(ByteString.copyFrom(Fixtures.verifyKey("bob")))))
            .addPeers(entry(CAROL_IP, 59559, "carol"))
            .build()
            .toByteArray();
    ServerContext dave = Fixtures.context("dave");
    NodeStore nodeStore = NodeStore.buildWithMemoryCacheOnly(dave);
    dave.setNodeStore(nodeStore);
    try {
      ByteBuffer frame = ByteBuffer.allocate(4 + list.length).putInt(list.length).put(list);
      frame.flip();

      new InboundCommandProcessor(dave)
          .parseCommand(Command.SEND_PEERLIST, frame, new Peer("203.0.113.1", 59558));

      assertThat(dave.getPeerList().size()).isEqualTo(1);
      assertThat(dave.getPeerList().get(new KademliaId(Fixtures.kademliaId("carol")))).isNotNull();
    } finally {
      nodeStore.close();
    }
  }
}
