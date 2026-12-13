package im.redpanda.golden;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.InvalidProtocolBufferException;
import im.redpanda.core.Command;
import im.redpanda.core.ServerContext;
import im.redpanda.proto.FlaschenpostPut;
import im.redpanda.routing.GMAck;
import im.redpanda.routing.GMContent;
import im.redpanda.routing.GMParser;
import im.redpanda.routing.GarlicMessage;
import im.redpanda.routing.PeerPerformanceTestGarlicMessageJob;
import im.redpanda.routing.graph.Node;
import im.redpanda.routing.graph.NodeStore;
import im.redpanda.transport.Peer;
import java.io.IOException;
import java.util.List;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;

/**
 * Golden bytes of the garlic message v2 ({@code [0x02][len][20 dest][12 nonce][32 eph][ctLen][ct]},
 * X25519 + HKDF-SHA-256 "garlic-v2" + AES-256-GCM with the destination as AAD).
 *
 * <ul>
 *   <li><b>Build:</b> the nested three-layer message exactly as the node builds it for its garlic
 *       path test ({@code PeerPerformanceTestGarlicMessageJob.calculateNestedGarlicMessages}),
 *       under fixed randomness → exact packet bytes; every layer is opened by the independent
 *       {@link Reference} decryptor and its plaintext pinned.
 *   <li><b>Peel:</b> checked-in packets go through the node's receive path ({@code GMParser.parse})
 *       at each hop: a relay hop decrypts its layer and forwards exactly the nested packet, the
 *       last hop yields the ACK. The packets for the second and third hop are built by {@link
 *       Reference} with fixed nonces/ephemeral keys, i.e. by an independent sender.
 * </ul>
 *
 * <p>Why separate packets per hop: the node's garlic dedup store ({@code GMStoreManager}) is a
 * JVM-wide static that also records every nested message a hop sees, so within one JVM a message
 * can pass {@code GMParser.parse} only once — no second hop would accept the packet the first one
 * just forwarded.
 *
 * <p>Production API used: {@code new GarlicMessage(ServerContext, NodeId)}, {@code
 * addGMContent(GMContent)}, {@code getContent()}, {@code getGMContent()}, {@code getDestination()},
 * {@code isTargetedToUs()}, {@code new GMAck(int)}, {@code GMAck.getAckid()}, {@code
 * GMParser.parse(ServerContext, byte[])}, {@code new
 * PeerPerformanceTestGarlicMessageJob(ServerContext)}, {@code calculateNestedGarlicMessages(List,
 * int)}, {@code new Node(ServerContext, NodeId)}, {@code NodeStore.buildWithMemoryCacheOnly /
 * close}, {@code FlaschenpostPut.parseFrom}, plus the peer plumbing of {@link Fixtures}.
 */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class GarlicMessageGoldenTest {

  private static final GoldenFile GOLDEN = GoldenFile.open("garlic-message");

  private static final int JOB_ID = 0x1A2B3C4D;

  @AfterAll
  static void save() throws IOException {
    GOLDEN.save();
  }

  /** What the node queued for the peer: the content of the single FlaschenpostPut frame. */
  private static byte[] takeForwarded(Peer peer) throws InvalidProtocolBufferException {
    FlaschenpostPut put =
        FlaschenpostPut.parseFrom(Fixtures.takeFrame(peer, Command.FLASCHENPOST_PUT));
    assertThat(put.getOhId().isEmpty()).isTrue();
    assertThat(put.getHopCount()).isZero();
    return put.getContent().toByteArray();
  }

  /** alice builds the path-test message alice → bob → carol → alice. */
  private static byte[] buildNested() {
    ServerContext alice = Fixtures.context("alice");
    NodeStore nodeStore = NodeStore.buildWithMemoryCacheOnly(alice);
    alice.setNodeStore(nodeStore);
    try {
      List<Node> path =
          List.of(
              new Node(alice, Fixtures.publicIdentity("alice")),
              new Node(alice, Fixtures.publicIdentity("bob")),
              new Node(alice, Fixtures.publicIdentity("carol")),
              new Node(alice, Fixtures.publicIdentity("alice")));
      PeerPerformanceTestGarlicMessageJob job = new PeerPerformanceTestGarlicMessageJob(alice);
      try (GoldenRandom.Session session = GoldenRandom.activate("garlic/nested")) {
        byte[] packet = job.calculateNestedGarlicMessages(path, JOB_ID);
        // per layer: 4 (flaschenpost id) + 12 (nonce) + 32 (ephemeral key)
        GOLDEN.number("nested.random-bytes-drawn", session.bytesDrawn());
        assertThat(session.bytesDrawn()).isEqualTo(3 * 48);
        return packet;
      }
    } finally {
      nodeStore.close();
    }
  }

  @Test
  @Order(1)
  void theNestedPathTestMessageIsBuiltByteForByte() {
    byte[] forBob = buildNested();
    GOLDEN.bytes("nested.packet.for-bob", forBob);

    // layers are created innermost first: alice (target), carol, bob
    String seed = "garlic/nested";
    Reference.Garlic outer = Reference.Garlic.parse(forBob);
    assertThat(outer.destination()).isEqualTo(Fixtures.kademliaId("bob"));
    assertThat(outer.nonce()).isEqualTo(GoldenRandom.streamBytes(seed, 96 + 4, 12));
    assertThat(outer.ephemeralPublic())
        .isEqualTo(Reference.x25519Public(GoldenRandom.streamBytes(seed, 96 + 16, 32)));
    byte[] bobPlaintext = outer.decrypt(Fixtures.x25519Private("bob"));
    GOLDEN.bytes("nested.plaintext.bob", bobPlaintext);

    byte[] forCarol = singleContent(bobPlaintext);
    GOLDEN.bytes("nested.packet.for-carol", forCarol);
    Reference.Garlic middle = Reference.Garlic.parse(forCarol);
    assertThat(middle.destination()).isEqualTo(Fixtures.kademliaId("carol"));
    assertThat(middle.nonce()).isEqualTo(GoldenRandom.streamBytes(seed, 48 + 4, 12));
    assertThat(middle.ephemeralPublic())
        .isEqualTo(Reference.x25519Public(GoldenRandom.streamBytes(seed, 48 + 16, 32)));
    byte[] carolPlaintext = middle.decrypt(Fixtures.x25519Private("carol"));
    GOLDEN.bytes("nested.plaintext.carol", carolPlaintext);

    byte[] forAlice = singleContent(carolPlaintext);
    GOLDEN.bytes("nested.packet.for-alice", forAlice);
    Reference.Garlic inner = Reference.Garlic.parse(forAlice);
    assertThat(inner.destination()).isEqualTo(Fixtures.kademliaId("alice"));
    assertThat(inner.nonce()).isEqualTo(GoldenRandom.streamBytes(seed, 4, 12));
    assertThat(inner.ephemeralPublic())
        .isEqualTo(Reference.x25519Public(GoldenRandom.streamBytes(seed, 16, 32)));
    byte[] alicePlaintext = inner.decrypt(Fixtures.x25519Private("alice"));
    GOLDEN.bytes("nested.plaintext.alice", alicePlaintext);
    assertThat(alicePlaintext).isEqualTo(Reference.garlicPlaintext(Reference.garlicAck(JOB_ID)));

    // the independent encryptor, fed with the same random bytes, produces the same packets
    assertThat(
            Reference.garlicPacket(
                Fixtures.x25519Public("alice"),
                Fixtures.kademliaId("alice"),
                alicePlaintext,
                GoldenRandom.streamBytes(seed, 4, 12),
                GoldenRandom.streamBytes(seed, 16, 32)))
        .isEqualTo(forAlice);
    assertThat(
            Reference.garlicPacket(
                Fixtures.x25519Public("bob"),
                Fixtures.kademliaId("bob"),
                Reference.garlicPlaintext(forCarol),
                GoldenRandom.streamBytes(seed, 96 + 4, 12),
                GoldenRandom.streamBytes(seed, 96 + 16, 32)))
        .isEqualTo(forBob);
  }

  private static byte[] singleContent(byte[] garlicPlaintext) {
    java.nio.ByteBuffer buffer = java.nio.ByteBuffer.wrap(garlicPlaintext);
    assertThat(buffer.getInt()).as("number of nested contents").isEqualTo(1);
    byte[] content = Reference.take(buffer, buffer.getInt());
    assertThat(buffer.hasRemaining()).isFalse();
    return content;
  }

  @Test
  @Order(2)
  void aLayerWithSeveralContentsIsBuiltByteForByte() {
    ServerContext alice = Fixtures.context("alice");
    byte[] packet;
    try (GoldenRandom.Session session = GoldenRandom.activate("garlic/two-contents")) {
      GarlicMessage message = new GarlicMessage(alice, Fixtures.publicIdentity("bob"));
      message.addGMContent(new GMAck(1));
      message.addGMContent(new GMAck(-2));
      packet = message.getContent();
      assertThat(session.bytesDrawn()).isEqualTo(48);
    }
    GOLDEN.bytes("two-contents.packet", packet);
    assertThat(Reference.Garlic.parse(packet).decrypt(Fixtures.x25519Private("bob")))
        .isEqualTo(Reference.garlicPlaintext(Reference.garlicAck(1), Reference.garlicAck(-2)));
  }

  /** First hop: bob opens the checked-in packet of the node and forwards carol's layer as is. */
  @Test
  @Order(3)
  void theFirstHopPeelsItsLayerAndForwardsTheNestedPacket() throws Exception {
    byte[] forBob = GOLDEN.input("nested.packet.for-bob");
    byte[] forCarol = GOLDEN.input("nested.packet.for-carol");
    ServerContext bob = Fixtures.context("bob");
    Peer carolPeer = Fixtures.connect(bob, "carol", 9502);

    GMContent parsed = GMParser.parse(bob, forBob);

    assertThat(parsed).isInstanceOf(GarlicMessage.class);
    GarlicMessage message = (GarlicMessage) parsed;
    assertThat(message.isTargetedToUs()).isTrue();
    assertThat(message.getGMContent()).hasSize(1);
    assertThat(message.getGMContent().get(0)).isInstanceOf(GarlicMessage.class);
    assertThat(message.getGMContent().get(0).getContent()).isEqualTo(forCarol);
    assertThat(takeForwarded(carolPeer)).isEqualTo(forCarol);
  }

  /** Middle hop, packet from an independent sender: carol forwards alice's layer. */
  @Test
  @Order(4)
  void aMiddleHopPeelsAPacketOfAnIndependentSender() throws Exception {
    byte[] forAlice =
        Reference.garlicPacket(
            Fixtures.x25519Public("alice"),
            Fixtures.kademliaId("alice"),
            Reference.garlicPlaintext(Reference.garlicAck(77)),
            Fixtures.counting(0x10, 12),
            Reference.sha256(Fixtures.ascii("garlic/reference/ephemeral-1")));
    byte[] forCarol =
        GOLDEN.input(
            "reference.packet.for-carol",
            () ->
                Reference.garlicPacket(
                    Fixtures.x25519Public("carol"),
                    Fixtures.kademliaId("carol"),
                    Reference.garlicPlaintext(forAlice),
                    Fixtures.counting(0x20, 12),
                    Reference.sha256(Fixtures.ascii("garlic/reference/ephemeral-2"))));
    ServerContext carol = Fixtures.context("carol");
    Peer alicePeer = Fixtures.connect(carol, "alice", 9503);

    GMContent parsed = GMParser.parse(carol, forCarol);

    assertThat(parsed).isInstanceOf(GarlicMessage.class);
    assertThat(((GarlicMessage) parsed).getGMContent()).hasSize(1);
    assertThat(takeForwarded(alicePeer)).isEqualTo(forAlice);
  }

  /** Last hop, checked-in packet: the target decrypts its layer and finds the ACK. */
  @Test
  @Order(5)
  void theTargetOpensACheckedInPacketAndFindsTheAck() {
    byte[] forDave =
        GOLDEN.input(
            "reference.packet.for-dave",
            () ->
                Reference.garlicPacket(
                    Fixtures.x25519Public("dave"),
                    Fixtures.kademliaId("dave"),
                    Reference.garlicPlaintext(Reference.garlicAck(0x0BADCAFE)),
                    Fixtures.counting(0x30, 12),
                    Reference.sha256(Fixtures.ascii("garlic/reference/ephemeral-3"))));
    ServerContext dave = Fixtures.context("dave");

    GMContent parsed = GMParser.parse(dave, forDave);

    assertThat(parsed).isInstanceOf(GarlicMessage.class);
    GarlicMessage message = (GarlicMessage) parsed;
    assertThat(message.getDestination().getBytes()).isEqualTo(Fixtures.kademliaId("dave"));
    assertThat(message.getGMContent()).hasSize(1);
    assertThat(message.getGMContent().get(0)).isInstanceOf(GMAck.class);
    assertThat(((GMAck) message.getGMContent().get(0)).getAckid()).isEqualTo(0x0BADCAFE);
  }

  /**
   * A flipped bit anywhere in the authenticated part (ciphertext, tag, nonce, ephemeral key) or in
   * the destination (the AAD) — the node opens nothing and forwards nothing.
   */
  @Test
  @Order(6)
  void tamperedPacketsYieldNoContent() {
    byte[] nested = Reference.garlicPlaintext(Reference.garlicAck(5));
    byte[] valid =
        Reference.garlicPacket(
            Fixtures.x25519Public("erin"),
            Fixtures.kademliaId("erin"),
            nested,
            Fixtures.counting(0x40, 12),
            Reference.sha256(Fixtures.ascii("garlic/reference/ephemeral-4")));
    ServerContext erin = Fixtures.context("erin");

    // [1][4][20 dest][12 nonce][32 eph][4][ct + tag]
    for (int position : new int[] {25, 37, 73, valid.length - 1}) {
      byte[] tampered = valid.clone();
      tampered[position] ^= 0x01;
      GMContent parsed = GMParser.parse(erin, tampered);
      assertThat(parsed).as("bit flip at %s", position).isInstanceOf(GarlicMessage.class);
      assertThat(((GarlicMessage) parsed).getGMContent()).as("bit flip at %s", position).isEmpty();
    }

    // encrypted for erin's key but addressed (AAD) to frank: frank cannot open it
    byte[] misaddressed =
        Reference.garlicPacket(
            Fixtures.x25519Public("erin"),
            Fixtures.kademliaId("frank"),
            nested,
            Fixtures.counting(0x50, 12),
            Reference.sha256(Fixtures.ascii("garlic/reference/ephemeral-5")));
    GMContent atFrank = GMParser.parse(Fixtures.context("frank"), misaddressed);
    assertThat(((GarlicMessage) atFrank).getGMContent()).isEmpty();

    // control: the untouched packet opens
    GMContent parsed = GMParser.parse(erin, valid);
    assertThat(((GarlicMessage) parsed).getGMContent()).hasSize(1);
  }
}
