package im.redpanda.golden;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.InvalidProtocolBufferException;
import im.redpanda.core.Command;
import im.redpanda.core.ServerContext;
import im.redpanda.ops.Log;
import im.redpanda.proto.FlaschenpostPut;
import im.redpanda.routing.GMAck;
import im.redpanda.routing.GMContent;
import im.redpanda.routing.GMParser;
import im.redpanda.routing.GarlicMessage;
import im.redpanda.routing.PeerPerformanceTestGarlicMessageJob;
import im.redpanda.routing.graph.Node;
import im.redpanda.routing.graph.NodeStore;
import im.redpanda.transport.Peer;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.extension.RegisterExtension;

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
 * <p><b>JVM-wide state (J0-11).</b> The node keeps two static dedup stores ({@code GMStoreManager}:
 * the garlic messages it has seen and the flaschenpost-v2 packet ids) and a static rate limiter for
 * reverse garlic ({@code ReverseGarlic.reflectionRateLimiter}, 60 emissions, one more per second).
 * So the results of this class depend on what other classes of a reused Surefire fork did before
 * (one that used up the limiter or replayed one of these packets would make it fail), and running
 * the class a second time in the same JVM fails: every packet is a duplicate by then. Run it in a
 * fresh JVM or once per fork, as Surefire does.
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

  @RegisterExtension static final GoldenFile GOLDEN = GoldenFile.open("garlic-message");

  private static final int JOB_ID = 0x1A2B3C4D;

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
   * A flipped bit anywhere in the packet behind the length field — destination (the AAD), nonce,
   * ephemeral key, ciphertext, tag: the node opens nothing and forwards nothing.
   *
   * <p>The cases fail for different reasons, and only some of them reach the AEAD at all:
   *
   * <ul>
   *   <li>a flipped <b>destination</b> byte makes the packet somebody else's — the node does not
   *       even try to decrypt, it would route it on (no route here, so nothing is sent);
   *   <li>the AAD binding itself — destination still this node, but the ciphertext was bound to
   *       another id — is shown with frank's packets below;
   *   <li>nonce, ephemeral key, ciphertext, tag: the GCM tag does not verify.
   * </ul>
   */
  @Test
  @Order(6)
  void tamperedPacketsYieldNoContent() {
    try (SentrySeam seam = SentrySeam.open()) {
      byte[] nested = Reference.garlicPlaintext(Reference.garlicAck(5));
      byte[] valid =
          Reference.garlicPacket(
              Fixtures.x25519Public("erin"),
              Fixtures.kademliaId("erin"),
              nested,
              Fixtures.counting(0x40, 12),
              Reference.sha256(Fixtures.ascii("garlic/reference/ephemeral-4")));
      ServerContext erin = Fixtures.context("erin");
      Peer bystander = Fixtures.connect(erin, "bob", 9504);

      // [1][4][20 dest][12 nonce][32 eph][4][ct + tag]:
      // 25 = first nonce byte, 37 = first byte of the ephemeral key, 73 = first ciphertext byte,
      // last = last byte of the tag — the destination is not among them, see below
      for (int position : new int[] {25, 37, 73, valid.length - 1}) {
        byte[] tampered = valid.clone();
        tampered[position] ^= 0x01;
        GMContent parsed = GMParser.parse(erin, tampered);
        assertThat(parsed).as("bit flip at %s", position).isInstanceOf(GarlicMessage.class);
        assertThat(((GarlicMessage) parsed).isTargetedToUs())
            .as("bit flip at %s", position)
            .isTrue();
        assertThat(((GarlicMessage) parsed).getGMContent())
            .as("bit flip at %s", position)
            .isEmpty();
      }

      // a flipped bit in the destination, bytes 5..24 (first, middle, last): no longer addressed to
      // erin, so she does not decrypt it; with no route to that id nothing is forwarded either.
      // One packet per position: the node's dedup store compares nonce, ephemeral key and
      // ciphertext
      // but not the destination, so a second copy that differs only there would be a duplicate.
      NodeStore nodeStore = NodeStore.buildWithMemoryCacheOnly(erin);
      erin.setNodeStore(nodeStore);
      try {
        for (int position : new int[] {5, 14, 24}) {
          byte[] tampered =
              Reference.garlicPacket(
                  Fixtures.x25519Public("erin"),
                  Fixtures.kademliaId("erin"),
                  nested,
                  Fixtures.counting(0x40 + position, 12),
                  Reference.sha256(Fixtures.ascii("garlic/reference/ephemeral-4")));
          tampered[position] ^= 0x01;
          GMContent parsed = GMParser.parse(erin, tampered);
          assertThat(parsed).as("bit flip at %s", position).isInstanceOf(GarlicMessage.class);
          assertThat(((GarlicMessage) parsed).isTargetedToUs())
              .as("bit flip at %s", position)
              .isFalse();
          assertThat(((GarlicMessage) parsed).getGMContent())
              .as("bit flip at %s", position)
              .isEmpty();
        }
      } finally {
        nodeStore.close();
      }
      assertThat(Fixtures.takeWritten(bystander)).as("nothing was forwarded").isEmpty();

      // the AAD binding proper: encrypted for frank's key and addressed to frank on the wire, but
      // the ciphertext was bound (AAD) to erin's id — only the associated data is wrong
      ServerContext frank = Fixtures.context("frank");
      Reference.Garlic boundToErin =
          Reference.Garlic.parse(
              Reference.garlicPacket(
                  Fixtures.x25519Public("frank"),
                  Fixtures.kademliaId("erin"),
                  nested,
                  Fixtures.counting(0x58, 12),
                  Reference.sha256(Fixtures.ascii("garlic/reference/ephemeral-6"))));
      assertThat(boundToErin.decrypt(Fixtures.x25519Private("frank"))).isEqualTo(nested);
      byte[] wrongAad =
          rewrap(boundToErin, Fixtures.kademliaId("frank"), boundToErin.ephemeralPublic());
      GMContent wrongAadAtFrank = GMParser.parse(frank, wrongAad);
      assertThat(((GarlicMessage) wrongAadAtFrank).isTargetedToUs()).isTrue();
      assertThat(((GarlicMessage) wrongAadAtFrank).getGMContent()).isEmpty();

      // encrypted for erin's key but addressed (and bound) to frank: frank cannot open it — because
      // he derives another key (his private key is not the one the sender encrypted for), not
      // because of the AAD, which is correct here
      byte[] misaddressed =
          Reference.garlicPacket(
              Fixtures.x25519Public("erin"),
              Fixtures.kademliaId("frank"),
              nested,
              Fixtures.counting(0x50, 12),
              Reference.sha256(Fixtures.ascii("garlic/reference/ephemeral-5")));
      GMContent atFrank = GMParser.parse(frank, misaddressed);
      assertThat(((GarlicMessage) atFrank).isTargetedToUs()).isTrue();
      assertThat(((GarlicMessage) atFrank).getGMContent()).isEmpty();

      // control: the untouched packet opens
      GMContent parsed = GMParser.parse(erin, valid);
      assertThat(((GarlicMessage) parsed).getGMContent()).hasSize(1);
      assertThat(seam.loud()).as("nothing may reach Log.sentry").isEmpty();
    }
  }

  /**
   * The same garlic-v2 message with the given destination and ephemeral key on the wire (nothing
   * re-encrypted).
   */
  private static byte[] rewrap(
      Reference.Garlic garlic, byte[] destination, byte[] ephemeralPublic) {
    int length = 20 + 12 + 32 + 4 + garlic.ciphertext().length;
    return java.nio.ByteBuffer.allocate(1 + 4 + length)
        .put((byte) 0x02)
        .putInt(length)
        .put(destination)
        .put(garlic.nonce())
        .put(ephemeralPublic)
        .putInt(garlic.ciphertext().length)
        .put(garlic.ciphertext())
        .array();
  }

  /**
   * Degenerate ephemeral X25519 keys (see {@link Fixtures#degenerateX25519Keys()}): the agreement
   * with such a key is the all-zero secret whatever the recipient's key is. The node must treat the
   * packet like any other it cannot authenticate — no exception leaves {@code GMParser.parse}, no
   * content, nothing forwarded.
   *
   * <p>Two packets per key: an honest packet whose ephemeral key was replaced, and the packet an
   * attacker would actually send — encrypted under the key that follows from the all-zero secret
   * (checked in). A node that let the degenerate agreement through would open the second one.
   */
  @Test
  @Order(7)
  void packetsWithADegenerateEphemeralKeyYieldNoContent() {
    try (SentrySeam seam = SentrySeam.open()) {
      byte[] nested = Reference.garlicPlaintext(Reference.garlicAck(0x0D15EA5E));
      ServerContext mallory = Fixtures.context("mallory");
      Peer bystander = Fixtures.connect(mallory, "bob", 9505);
      Reference.Garlic honest =
          Reference.Garlic.parse(
              Reference.garlicPacket(
                  Fixtures.x25519Public("mallory"),
                  Fixtures.kademliaId("mallory"),
                  nested,
                  Fixtures.counting(0x60, 12),
                  Reference.sha256(Fixtures.ascii("garlic/reference/ephemeral-7"))));

      int index = 0;
      for (Map.Entry<String, byte[]> key : Fixtures.degenerateX25519Keys().entrySet()) {
        byte[] ephemeral = key.getValue();
        byte[] nonce = Fixtures.counting(0x70 + index++, 12);

        // the honest packet with nothing but the ephemeral key on the wire replaced
        byte[] replaced = rewrap(honest, Fixtures.kademliaId("mallory"), ephemeral);
        byte[] forged =
            GOLDEN.input(
                "degenerate." + key.getKey() + ".forged-packet",
                () ->
                    Reference.garlicPacketForSharedSecret(
                        new byte[32], ephemeral, Fixtures.kademliaId("mallory"), nested, nonce));
        assertThat(Reference.Garlic.parse(forged).ephemeralPublic()).isEqualTo(ephemeral);

        for (byte[] packet : List.of(replaced, forged)) {
          GMContent parsed = GMParser.parse(mallory, packet);
          assertThat(parsed).as(key.getKey()).isInstanceOf(GarlicMessage.class);
          assertThat(((GarlicMessage) parsed).isTargetedToUs()).as(key.getKey()).isTrue();
          assertThat(((GarlicMessage) parsed).getGMContent()).as(key.getKey()).isEmpty();
        }
      }
      assertThat(Fixtures.takeWritten(bystander)).as("nothing was forwarded").isEmpty();

      // control: the honest packet opens
      GMContent parsed =
          GMParser.parse(
              mallory, rewrap(honest, Fixtures.kademliaId("mallory"), honest.ephemeralPublic()));
      assertThat(((GarlicMessage) parsed).getGMContent()).hasSize(1);
      assertThat(seam.loud()).as("nothing may reach Log.sentry").isEmpty();
    }
  }

  /** The seam of the reject cases above sees a real {@code Log.sentry} call. */
  @Test
  @Order(8)
  void theSentrySeamSeesARealLogSentryCall() {
    try (SentrySeam seam = SentrySeam.open()) {
      Log.sentry(new java.security.GeneralSecurityException("control"));
      assertThat(seam.loud()).hasSize(1);
    }
  }
}
