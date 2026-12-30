package im.redpanda.golden;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.Command;
import im.redpanda.core.ServerContext;
import im.redpanda.identity.KademliaId;
import im.redpanda.mailbox.OhId;
import im.redpanda.mailbox.OutboundHandleStore;
import im.redpanda.mailbox.OutboundMailboxStore;
import im.redpanda.mailbox.OutboundService;
import im.redpanda.mailbox.OutboundStore;
import im.redpanda.mailbox.ReturnPath;
import im.redpanda.ops.Log;
import im.redpanda.outbound.v1.MailItem;
import im.redpanda.outbound.v1.RoutingAck;
import im.redpanda.routing.GarlicRouter;
import im.redpanda.routing.ReverseGarlic;
import im.redpanda.transport.Peer;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * Golden bytes of flaschenpost v2 — the fixed 2048-byte onion packet ({@code [0x02][4 packet_id][20
 * next_hop][12 nonce][32 eph][4 ctLen][ct][random padding]}, X25519 + HKDF-SHA-256
 * "flaschenpost-v2" + AES-256-GCM with the next hop as AAD) — and of the reverse garlic the node
 * builds along a return path.
 *
 * <ul>
 *   <li><b>Build:</b> {@code ReverseGarlic.sendTaggedPayload} over three return-path hops under
 *       fixed randomness → the exact 2048 bytes; every layer is opened by the independent {@link
 *       Reference} decryptor and rebuilt by the independent encryptor from the same random bytes.
 *   <li><b>Peel:</b> each hop feeds a checked-in packet into the relay ({@code
 *       GarlicRouter.handle}): hop 1 and 2 forward a rebuilt packet (pinned, fresh packet id and
 *       padding under fixed randomness), hop 3 deposits payload and session tag into the mailbox.
 *   <li>Packets of an independent sender (built by {@link Reference}) for {@code CMD_FORWARD},
 *       {@code CMD_DELIVER} and {@code CMD_DELIVER_ACKED} (whose R-ACK onion is checked through the
 *       reference decryptor), plus tampered packets.
 * </ul>
 *
 * <p>The relay's dedup of packet ids is a JVM-wide static, so every packet in this class has its
 * own id and is handled exactly once.
 *
 * <p><b>JVM-wide state (J0-11).</b> The node keeps two static dedup stores ({@code GMStoreManager}:
 * the garlic messages it has seen and the flaschenpost-v2 packet ids) and a static rate limiter for
 * reverse garlic ({@code ReverseGarlic.reflectionRateLimiter}, 60 emissions, one more per second).
 * So the results of this class depend on what other classes of a reused Surefire fork did before
 * (one that used up the limiter or replayed one of these packets would make it fail), and running
 * the class a second time in the same JVM fails: every packet is a duplicate by then. Run it in a
 * fresh JVM or once per fork, as Surefire does.
 *
 * <p>Production API used: {@code ReverseGarlic.sendTaggedPayload(ServerContext, ReturnPath,
 * byte[])}, {@code GarlicRouter.handle(ServerContext, byte[])}, {@code new ReturnPath(OhId, byte[],
 * List<Hop>)}, {@code new ReturnPath.Hop(KademliaId, byte[])}, {@code ReturnPath.serialize()},
 * {@code OhId.fromBytes}, {@code new KademliaId(byte[])}, {@code new
 * OutboundService(OutboundStore)}, {@code OutboundStore.inMemory / handles / mailbox}, {@code
 * OutboundHandleStore.put}, {@code new HandleRecord(byte[], long, long)}, {@code
 * OutboundMailboxStore.fetchMessages(OhId, int)}, {@code ServerContext.setOutboundService}, the
 * protobuf messages {@code MailItem} and {@code RoutingAck}, plus the peer plumbing of {@link
 * Fixtures}.
 */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class FlaschenpostGoldenTest {

  @RegisterExtension static final GoldenFile GOLDEN = GoldenFile.open("flaschenpost");

  private static final byte CMD_FORWARD = 0x01;
  private static final byte CMD_DELIVER = 0x02;
  private static final byte CMD_DELIVER_TAGGED = 0x03;
  private static final byte CMD_DELIVER_ACKED = 0x04;

  private static final byte[] OH_ID = Fixtures.counting(0xA0, 20);
  private static final byte[] SESSION_TAG = Fixtures.counting(0xB0, 16);
  private static final byte[] PAYLOAD =
      Fixtures.ascii("reverse garlic payload for the golden test");

  /** Header bytes in front of a layer body: version + packet id + next hop. */
  private static final int PACKET_PREFIX = 1 + 4 + 20;

  /** A node that hosts the mailbox {@code ohId}. */
  private record Host(ServerContext context, OutboundMailboxStore mailbox) {}

  private static Host host(String name, byte[] ohId) {
    ServerContext context = Fixtures.context(name);
    OutboundStore store = OutboundStore.inMemory();
    // the handle only has to be alive while the test runs; nothing pinned depends on these times
    long now = System.currentTimeMillis();
    store
        .handles()
        .put(
            OhId.fromBytes(ohId),
            new OutboundHandleStore.HandleRecord(new byte[32], now, now + 3_600_000));
    context.setOutboundService(new OutboundService(store, context.getOwnNodeId()));
    return new Host(context, store.mailbox());
  }

  private static ReturnPath.Hop hop(String name) {
    return new ReturnPath.Hop(
        new KademliaId(Fixtures.kademliaId(name)), Fixtures.x25519Public(name));
  }

  private static byte[] forwardPlaintext(String nextHop, byte[] body) {
    return Reference.concat(new byte[] {CMD_FORWARD}, Fixtures.kademliaId(nextHop), body);
  }

  private static byte[] bodyOf(byte[] forwardPlaintext) {
    return Arrays.copyOfRange(forwardPlaintext, 1 + 20, forwardPlaintext.length);
  }

  private static byte[] taggedDeliverPlaintext(byte[] ohId, byte[] tag, byte[] payload) {
    return ByteBuffer.allocate(1 + 20 + 16 + 4 + payload.length)
        .put(CMD_DELIVER_TAGGED)
        .put(ohId)
        .put(tag)
        .putInt(payload.length)
        .put(payload)
        .array();
  }

  /**
   * What a relay must emit for a peeled forward layer when its randomness is the stream of {@code
   * seed} from {@code offset}: a fresh packet id (4 bytes) and the padding.
   */
  private static byte[] expectedRebuild(String seed, long offset, String nextHop, byte[] body) {
    int packetId = ByteBuffer.wrap(GoldenRandom.streamBytes(seed, offset, 4)).getInt();
    int paddingLength = Reference.Flaschenpost.PACKET_SIZE - PACKET_PREFIX - body.length;
    return Reference.flaschenpostPacket(
        packetId,
        Fixtures.kademliaId(nextHop),
        body,
        GoldenRandom.streamBytes(seed, offset + 4, paddingLength));
  }

  // ---------------------------------------------------------------------------------------------
  // build: the node's reverse garlic over three return-path hops
  // ---------------------------------------------------------------------------------------------

  @Test
  @Order(1)
  void theReverseGarlicOnionIsBuiltByteForByte() {
    String seed = "flaschenpost/reverse-garlic";
    ServerContext dora = Fixtures.context("dora");
    Peer alicePeer = Fixtures.connect(dora, "alice", 9601);
    ReturnPath returnPath =
        new ReturnPath(
            OhId.fromBytes(OH_ID), SESSION_TAG, List.of(hop("alice"), hop("bob"), hop("carol")));
    GOLDEN.bytes("return-path.serialized", returnPath.serialize());

    long drawn;
    try (GoldenRandom.Session session = GoldenRandom.activate(seed)) {
      ReverseGarlic.sendTaggedPayload(dora, returnPath, PAYLOAD);
      drawn = session.bytesDrawn();
    }
    byte[] packet = Fixtures.takeFrame(alicePeer, Command.FLASCHENPOST_V2);
    GOLDEN.bytes("reverse-garlic.packet.for-alice", packet);
    GOLDEN.number("reverse-garlic.random-bytes-drawn", drawn);

    // --- every layer opened by the independent decryptor ---
    Reference.Flaschenpost outer = Reference.Flaschenpost.parse(packet);
    assertThat(outer.nextHop()).isEqualTo(Fixtures.kademliaId("alice"));
    byte[] alicePlaintext = outer.decrypt(Fixtures.x25519Private("alice"));
    GOLDEN.bytes("reverse-garlic.plaintext.alice", alicePlaintext);
    assertThat(Arrays.copyOf(alicePlaintext, 21))
        .isEqualTo(Reference.concat(new byte[] {CMD_FORWARD}, Fixtures.kademliaId("bob")));

    Reference.Flaschenpost middle =
        Reference.Flaschenpost.parse(
            Reference.flaschenpostPacket(
                1, Fixtures.kademliaId("bob"), bodyOf(alicePlaintext), new byte[2048]));
    byte[] bobPlaintext = middle.decrypt(Fixtures.x25519Private("bob"));
    GOLDEN.bytes("reverse-garlic.plaintext.bob", bobPlaintext);
    assertThat(Arrays.copyOf(bobPlaintext, 21))
        .isEqualTo(Reference.concat(new byte[] {CMD_FORWARD}, Fixtures.kademliaId("carol")));

    Reference.Flaschenpost inner =
        Reference.Flaschenpost.parse(
            Reference.flaschenpostPacket(
                2, Fixtures.kademliaId("carol"), bodyOf(bobPlaintext), new byte[2048]));
    byte[] carolPlaintext = inner.decrypt(Fixtures.x25519Private("carol"));
    GOLDEN.bytes("reverse-garlic.plaintext.carol", carolPlaintext);
    assertThat(carolPlaintext).isEqualTo(taggedDeliverPlaintext(OH_ID, SESSION_TAG, PAYLOAD));

    // --- and rebuilt by the independent encryptor from the same random bytes ---
    // draw order: per layer, innermost first, 12 nonce + 32 ephemeral key; then 4 packet id; then
    // the padding
    byte[] carolBody =
        Reference.flaschenpostLayer(
            Fixtures.x25519Public("carol"),
            Fixtures.kademliaId("carol"),
            carolPlaintext,
            GoldenRandom.streamBytes(seed, 0, 12),
            GoldenRandom.streamBytes(seed, 12, 32));
    byte[] bobBody =
        Reference.flaschenpostLayer(
            Fixtures.x25519Public("bob"),
            Fixtures.kademliaId("bob"),
            forwardPlaintext("carol", carolBody),
            GoldenRandom.streamBytes(seed, 44, 12),
            GoldenRandom.streamBytes(seed, 56, 32));
    byte[] aliceBody =
        Reference.flaschenpostLayer(
            Fixtures.x25519Public("alice"),
            Fixtures.kademliaId("alice"),
            forwardPlaintext("bob", bobBody),
            GoldenRandom.streamBytes(seed, 88, 12),
            GoldenRandom.streamBytes(seed, 100, 32));
    assertThat(packet).isEqualTo(expectedRebuild(seed, 132, "alice", aliceBody));
    assertThat(drawn).isEqualTo(132 + 4 + (2048 - PACKET_PREFIX - aliceBody.length));
  }

  // ---------------------------------------------------------------------------------------------
  // peel: checked-in packets through the relay, hop by hop
  // ---------------------------------------------------------------------------------------------

  @Test
  @Order(2)
  void theFirstHopPeelsTheCheckedInPacketAndForwardsARebuiltOne() {
    String seed = "flaschenpost/hop-alice";
    byte[] packet = GOLDEN.input("reverse-garlic.packet.for-alice");
    byte[] plaintext = GOLDEN.input("reverse-garlic.plaintext.alice");
    ServerContext alice = Fixtures.context("alice");
    Peer bobPeer = Fixtures.connect(alice, "bob", 9602);

    long drawn;
    try (GoldenRandom.Session session = GoldenRandom.activate(seed)) {
      GarlicRouter.handle(alice, packet);
      drawn = session.bytesDrawn();
    }
    byte[] forwarded = Fixtures.takeFrame(bobPeer, Command.FLASCHENPOST_V2);

    GOLDEN.bytes("reverse-garlic.packet.for-bob", forwarded);
    assertThat(forwarded).isEqualTo(expectedRebuild(seed, 0, "bob", bodyOf(plaintext)));
    assertThat(drawn).isEqualTo(2048 - PACKET_PREFIX - bodyOf(plaintext).length + 4);
  }

  @Test
  @Order(3)
  void theSecondHopPeelsTheCheckedInPacketAndForwardsARebuiltOne() {
    String seed = "flaschenpost/hop-bob";
    byte[] packet = GOLDEN.input("reverse-garlic.packet.for-bob");
    byte[] plaintext = GOLDEN.input("reverse-garlic.plaintext.bob");
    ServerContext bob = Fixtures.context("bob");
    Peer carolPeer = Fixtures.connect(bob, "carol", 9603);

    try (GoldenRandom.Session session = GoldenRandom.activate(seed)) {
      GarlicRouter.handle(bob, packet);
    }
    byte[] forwarded = Fixtures.takeFrame(carolPeer, Command.FLASCHENPOST_V2);

    GOLDEN.bytes("reverse-garlic.packet.for-carol", forwarded);
    assertThat(forwarded).isEqualTo(expectedRebuild(seed, 0, "carol", bodyOf(plaintext)));
  }

  @Test
  @Order(4)
  void theLastHopPeelsTheCheckedInPacketAndDepositsPayloadAndSessionTag() {
    String seed = "flaschenpost/hop-carol";
    byte[] packet = GOLDEN.input("reverse-garlic.packet.for-carol");
    Host carol = host("carol", OH_ID);

    long drawn;
    try (GoldenRandom.Session session = GoldenRandom.activate(seed)) {
      GarlicRouter.handle(carol.context(), packet);
      drawn = session.bytesDrawn();
    }

    List<MailItem> items = carol.mailbox().fetchMessages(OhId.fromBytes(OH_ID), 10);
    assertThat(items).hasSize(1);
    assertThat(items.get(0).getPayload().toByteArray()).isEqualTo(PAYLOAD);
    assertThat(items.get(0).getSessionTag().toByteArray()).isEqualTo(SESSION_TAG);
    // the mail item id is a random UUIDv4: 16 random bytes with version and variant bits set
    byte[] expectedId = GoldenRandom.streamBytes(seed, 0, 16);
    expectedId[6] = (byte) ((expectedId[6] & 0x0F) | 0x40);
    expectedId[8] = (byte) ((expectedId[8] & 0x3F) | 0x80);
    assertThat(items.get(0).getMessageId().toByteArray()).isEqualTo(expectedId);
    assertThat(drawn).isEqualTo(16);
    GOLDEN.bytes("reverse-garlic.mail-item-id", items.get(0).getMessageId().toByteArray());
  }

  // ---------------------------------------------------------------------------------------------
  // packets of an independent sender
  // ---------------------------------------------------------------------------------------------

  /** A two-layer client packet: erin forwards, frank delivers (untagged) into the mailbox. */
  @Test
  @Order(5)
  void aClientBuiltPacketIsForwardedAndDelivered() {
    byte[] ohId = Fixtures.counting(0x11, 20);
    byte[] payload = Fixtures.ascii("client payload");
    byte[] deliver =
        ByteBuffer.allocate(1 + 20 + 4 + payload.length + 7)
            .put(CMD_DELIVER)
            .put(ohId)
            .putInt(payload.length)
            .put(payload)
            .put(new byte[7]) // optional padding inside the layer, ignored by the node
            .array();
    byte[] frankBody =
        Reference.flaschenpostLayer(
            Fixtures.x25519Public("frank"),
            Fixtures.kademliaId("frank"),
            deliver,
            Fixtures.counting(0x21, 12),
            Reference.sha256(Fixtures.ascii("flaschenpost/reference/ephemeral-1")));
    byte[] erinBody =
        Reference.flaschenpostLayer(
            Fixtures.x25519Public("erin"),
            Fixtures.kademliaId("erin"),
            forwardPlaintext("frank", frankBody),
            Fixtures.counting(0x31, 12),
            Reference.sha256(Fixtures.ascii("flaschenpost/reference/ephemeral-2")));
    byte[] forErin =
        GOLDEN.input(
            "client.packet.for-erin",
            () ->
                Reference.flaschenpostPacket(
                    0x0E010001, Fixtures.kademliaId("erin"), erinBody, Fixtures.counting(1, 2048)));

    String seed = "flaschenpost/hop-erin";
    ServerContext erin = Fixtures.context("erin");
    Peer frankPeer = Fixtures.connect(erin, "frank", 9605);
    try (GoldenRandom.Session session = GoldenRandom.activate(seed)) {
      GarlicRouter.handle(erin, forErin);
    }
    byte[] forFrank = Fixtures.takeFrame(frankPeer, Command.FLASCHENPOST_V2);
    GOLDEN.bytes("client.packet.for-frank", forFrank);
    assertThat(forFrank).isEqualTo(expectedRebuild(seed, 0, "frank", frankBody));

    Host frank = host("frank", ohId);
    GarlicRouter.handle(frank.context(), forFrank);
    List<MailItem> items = frank.mailbox().fetchMessages(OhId.fromBytes(ohId), 10);
    assertThat(items).hasSize(1);
    assertThat(items.get(0).getPayload().toByteArray()).isEqualTo(payload);
    assertThat(items.get(0).getSessionTag().isEmpty()).isTrue();
  }

  /**
   * An acked deliver: the node deposits and answers with an R-ACK onion along the return path. The
   * R-ACK carries the node's clock, so its bytes cannot be checked in; instead the reference
   * decryptor opens it and the reference encryptor rebuilds the identical packet from the opened
   * plaintext and the fixed random bytes.
   */
  @Test
  @Order(6)
  void anAckedDeliverIsAnsweredWithAReverseGarlicRoutingAck() throws Exception {
    String seed = "flaschenpost/acked-deliver";
    byte[] ohId = Fixtures.counting(0x41, 20);
    byte[] ackOhId = Fixtures.counting(0x51, 20);
    byte[] ackTag = Fixtures.counting(0x61, 16);
    byte[] payload = Fixtures.ascii("acked payload");
    ReturnPath returnPath =
        new ReturnPath(OhId.fromBytes(ackOhId), ackTag, List.of(hop("grace"), hop("heidi")));
    byte[] returnPathBytes = returnPath.serialize();
    byte[] deliver =
        ByteBuffer.allocate(1 + 20 + 1 + returnPathBytes.length + 4 + payload.length)
            .put(CMD_DELIVER_ACKED)
            .put(ohId)
            .put((byte) 0) // no session tag
            .put(returnPathBytes)
            .putInt(payload.length)
            .put(payload)
            .array();
    byte[] packet =
        Reference.flaschenpostPacket(
            0x0E010002,
            Fixtures.kademliaId("frank"),
            Reference.flaschenpostLayer(
                Fixtures.x25519Public("frank"),
                Fixtures.kademliaId("frank"),
                deliver,
                Fixtures.counting(0x71, 12),
                Reference.sha256(Fixtures.ascii("flaschenpost/reference/ephemeral-3"))),
            new byte[2048]);
    Host frank = host("frank", ohId);
    Peer gracePeer = Fixtures.connect(frank.context(), "grace", 9606);

    try (GoldenRandom.Session session = GoldenRandom.activate(seed)) {
      GarlicRouter.handle(frank.context(), packet);
    }

    assertThat(frank.mailbox().fetchMessages(OhId.fromBytes(ohId), 10)).hasSize(1);
    byte[] ackPacket = Fixtures.takeFrame(gracePeer, Command.FLASCHENPOST_V2);
    Reference.Flaschenpost outer = Reference.Flaschenpost.parse(ackPacket);
    assertThat(outer.nextHop()).isEqualTo(Fixtures.kademliaId("grace"));
    byte[] gracePlaintext = outer.decrypt(Fixtures.x25519Private("grace"));
    byte[] heidiPlaintext =
        Reference.Flaschenpost.parse(
                Reference.flaschenpostPacket(
                    3, Fixtures.kademliaId("heidi"), bodyOf(gracePlaintext), new byte[2048]))
            .decrypt(Fixtures.x25519Private("heidi"));
    ByteBuffer ack = ByteBuffer.wrap(heidiPlaintext);
    assertThat(ack.get()).isEqualTo(CMD_DELIVER_TAGGED);
    assertThat(Reference.take(ack, 20)).isEqualTo(ackOhId);
    assertThat(Reference.take(ack, 16)).isEqualTo(ackTag);
    RoutingAck routingAck = RoutingAck.parseFrom(Reference.take(ack, ack.getInt()));
    assertThat(ack.hasRemaining()).isFalse();
    assertThat(routingAck.getStatus()).as("0 = stored").isZero();
    assertThat(routingAck.getTimestampMs()).isPositive();

    // draw order at the depositing node: 16 (mail item id), then the onion as in the build test
    byte[] heidiBody =
        Reference.flaschenpostLayer(
            Fixtures.x25519Public("heidi"),
            Fixtures.kademliaId("heidi"),
            heidiPlaintext,
            GoldenRandom.streamBytes(seed, 16, 12),
            GoldenRandom.streamBytes(seed, 28, 32));
    byte[] graceBody =
        Reference.flaschenpostLayer(
            Fixtures.x25519Public("grace"),
            Fixtures.kademliaId("grace"),
            forwardPlaintext("heidi", heidiBody),
            GoldenRandom.streamBytes(seed, 60, 12),
            GoldenRandom.streamBytes(seed, 72, 32));
    assertThat(ackPacket).isEqualTo(expectedRebuild(seed, 104, "grace", graceBody));
  }

  /**
   * A flipped bit in the nonce, the ephemeral key, the ciphertext or the tag, or a layer bound to
   * another next hop than the one on the wire: the relay forwards nothing. (Each variant gets its
   * own packet id — the id is not authenticated and the relay drops ids it has seen.)
   */
  @Test
  @Order(7)
  void tamperedPacketsAreDropped() {
    try (SentrySeam seam = SentrySeam.open()) {
      byte[] forward =
          forwardPlaintext(
              "judy",
              Reference.flaschenpostLayer(
                  Fixtures.x25519Public("judy"),
                  Fixtures.kademliaId("judy"),
                  taggedDeliverPlaintext(OH_ID, SESSION_TAG, PAYLOAD),
                  Fixtures.counting(0x81, 12),
                  Reference.sha256(Fixtures.ascii("flaschenpost/reference/ephemeral-4"))));
      byte[] body =
          Reference.flaschenpostLayer(
              Fixtures.x25519Public("ivan"),
              Fixtures.kademliaId("ivan"),
              forward,
              Fixtures.counting(0x91, 12),
              Reference.sha256(Fixtures.ascii("flaschenpost/reference/ephemeral-5")));
      ServerContext ivan = Fixtures.context("ivan");
      Peer judyPeer = Fixtures.connect(ivan, "judy", 9607);

      // [1][4 id][20 next hop][12 nonce][32 eph][4 ctLen][ct + tag]
      int ciphertextStart = PACKET_PREFIX + 12 + 32 + 4;
      int ciphertextEnd = PACKET_PREFIX + body.length;
      List<Integer> positions = new ArrayList<>();
      positions.add(PACKET_PREFIX); // nonce
      positions.add(PACKET_PREFIX + 12); // ephemeral key
      positions.add(ciphertextStart); // command byte of the layer
      positions.add(ciphertextEnd - 1); // tag
      int packetId = 0x0E020000;
      for (int position : positions) {
        byte[] tampered =
            Reference.flaschenpostPacket(
                packetId++, Fixtures.kademliaId("ivan"), body, new byte[2048]);
        tampered[position] ^= 0x01;
        GarlicRouter.handle(ivan, tampered);
        assertThat(Fixtures.takeWritten(judyPeer)).as("bit flip at %s", position).isEmpty();
      }

      // encrypted for ivan's key but addressed (and bound, AAD) to judy, asking judy to forward
      // to ivan: judy's relay cannot open it — because she derives another key (her private key
      // is not the one the sender encrypted for), not because of the AAD, which is consistent
      // here; ivan never tries, it is not addressed to him. Had judy opened it, she would have
      // forwarded a packet to her only peer, ivan — see the control below. The AAD binding proper
      // is the next case.
      byte[] backToIvan = forwardPlaintext("ivan", body);
      ServerContext judy = Fixtures.context("judy");
      Peer ivanPeerOfJudy = Fixtures.connect(judy, "ivan", 9608);
      byte[] misaddressed =
          Reference.flaschenpostPacket(
              packetId++,
              Fixtures.kademliaId("judy"),
              Reference.flaschenpostLayer(
                  Fixtures.x25519Public("ivan"),
                  Fixtures.kademliaId("judy"),
                  backToIvan,
                  Fixtures.counting(0x93, 12),
                  Reference.sha256(Fixtures.ascii("flaschenpost/reference/ephemeral-12"))),
              new byte[2048]);
      GarlicRouter.handle(judy, misaddressed);
      assertThat(Fixtures.takeWritten(ivanPeerOfJudy)).as("sealed for ivan's key").isEmpty();
      // control: the same layer sealed for judy's key is opened and forwarded to ivan
      GarlicRouter.handle(
          judy,
          Reference.flaschenpostPacket(
              packetId++,
              Fixtures.kademliaId("judy"),
              Reference.flaschenpostLayer(
                  Fixtures.x25519Public("judy"),
                  Fixtures.kademliaId("judy"),
                  backToIvan,
                  Fixtures.counting(0x94, 12),
                  Reference.sha256(Fixtures.ascii("flaschenpost/reference/ephemeral-13"))),
              new byte[2048]));
      assertThat(Fixtures.takeFrame(ivanPeerOfJudy, Command.FLASCHENPOST_V2)).hasSize(2048);

      // the AAD binding proper: encrypted for ivan's key and addressed to ivan on the wire, but the
      // ciphertext was bound (AAD) to judy's id — only the associated data is wrong
      byte[] boundToJudy =
          Reference.flaschenpostLayer(
              Fixtures.x25519Public("ivan"),
              Fixtures.kademliaId("judy"),
              forward,
              Fixtures.counting(0x92, 12),
              Reference.sha256(Fixtures.ascii("flaschenpost/reference/ephemeral-6")));
      // (ivan's key does open it when the associated data is judy's id)
      assertThat(
              Reference.Flaschenpost.parse(
                      Reference.flaschenpostPacket(
                          4, Fixtures.kademliaId("judy"), boundToJudy, new byte[2048]))
                  .decrypt(Fixtures.x25519Private("ivan")))
          .isEqualTo(forward);
      GarlicRouter.handle(
          ivan,
          Reference.flaschenpostPacket(
              packetId++, Fixtures.kademliaId("ivan"), boundToJudy, new byte[2048]));
      assertThat(Fixtures.takeWritten(judyPeer)).as("layer bound to another next hop").isEmpty();

      // control: untouched, it is forwarded; a second time it is a duplicate
      byte[] valid =
          Reference.flaschenpostPacket(packetId, Fixtures.kademliaId("ivan"), body, new byte[2048]);
      GarlicRouter.handle(ivan, valid);
      assertThat(Fixtures.takeFrame(judyPeer, Command.FLASCHENPOST_V2)).hasSize(2048);
      GarlicRouter.handle(ivan, valid);
      assertThat(Fixtures.takeWritten(judyPeer)).as("duplicate packet id").isEmpty();
      assertThat(seam.loud()).as("nothing may reach Log.sentry").isEmpty();
    }
  }

  /** A layer that delivers {@code payload} untagged into the mailbox {@code ohId}. */
  private static byte[] deliverPlaintext(byte[] ohId, byte[] payload) {
    return ByteBuffer.allocate(1 + 20 + 4 + payload.length)
        .put(CMD_DELIVER)
        .put(ohId)
        .putInt(payload.length)
        .put(payload)
        .array();
  }

  /**
   * Degenerate ephemeral X25519 keys (see {@link Fixtures#degenerateX25519Keys()}) in the layer the
   * relay is asked to peel: {@code GarlicRouter.handle} must not throw and must neither forward nor
   * deposit anything.
   *
   * <p>Two packets per key: an honest layer whose ephemeral key was replaced, and the layer an
   * attacker would actually send — a deliver into a mailbox this node hosts, encrypted under the
   * key that follows from the all-zero secret. A relay that let the degenerate agreement through
   * would deposit the second one.
   */
  @Test
  @Order(8)
  void packetsWithADegenerateEphemeralKeyAreDropped() {
    try (SentrySeam seam = SentrySeam.open()) {
      byte[] ohId = Fixtures.counting(0x71, 20);
      byte[] deliver = deliverPlaintext(ohId, Fixtures.ascii("must never arrive"));
      Host oscar = host("oscar", ohId);
      Peer bystander = Fixtures.connect(oscar.context(), "bob", 9609);
      byte[] honestBody =
          Reference.flaschenpostLayer(
              Fixtures.x25519Public("oscar"),
              Fixtures.kademliaId("oscar"),
              deliver,
              Fixtures.counting(0xA1, 12),
              Reference.sha256(Fixtures.ascii("flaschenpost/reference/ephemeral-7")));

      int packetId = 0x0E030000;
      int index = 0;
      for (Map.Entry<String, byte[]> key : Fixtures.degenerateX25519Keys().entrySet()) {
        byte[] ephemeral = key.getValue();

        // the honest layer with nothing but the ephemeral key replaced: [12 nonce][32 eph]...
        byte[] replacedBody = honestBody.clone();
        System.arraycopy(ephemeral, 0, replacedBody, 12, 32);
        byte[] forgedBody =
            Reference.flaschenpostLayerForSharedSecret(
                new byte[32],
                ephemeral,
                Fixtures.kademliaId("oscar"),
                deliver,
                Fixtures.counting(0xB1 + index++, 12));

        for (byte[] body : List.of(replacedBody, forgedBody)) {
          GarlicRouter.handle(
              oscar.context(),
              Reference.flaschenpostPacket(
                  packetId++, Fixtures.kademliaId("oscar"), body, new byte[2048]));
          assertThat(oscar.mailbox().fetchMessages(OhId.fromBytes(ohId), 10))
              .as(key.getKey())
              .isEmpty();
          assertThat(Fixtures.takeWritten(bystander)).as(key.getKey()).isEmpty();
        }
      }

      // control: the honest layer is deposited
      GarlicRouter.handle(
          oscar.context(),
          Reference.flaschenpostPacket(
              packetId, Fixtures.kademliaId("oscar"), honestBody, new byte[2048]));
      assertThat(oscar.mailbox().fetchMessages(OhId.fromBytes(ohId), 10)).hasSize(1);
      assertThat(seam.loud()).as("nothing may reach Log.sentry").isEmpty();
    }
  }

  /**
   * Length floor and ceiling of the layer ciphertext: {@code [tag + 1, 2048 - 73]}. A layer must
   * carry at least its command byte, so a packet whose ciphertext is exactly one GCM tag — here a
   * <i>valid</i> encryption of the empty plaintext under the relay's key — is malformed and dropped
   * silently, as is every other length outside the bounds. Nothing is thrown, nothing is forwarded
   * or deposited.
   */
  @Test
  @Order(9)
  void layersBelowTheMinimumOrAboveTheMaximumCiphertextLengthAreDropped() {
    try (SentrySeam seam = SentrySeam.open()) {
      byte[] ohId = Fixtures.counting(0x81, 20);
      Host peggy = host("peggy", ohId);
      Peer bystander = Fixtures.connect(peggy.context(), "bob", 9610);
      int packetId = 0x0E040000;

      // exactly the tag: the empty plaintext, correctly encrypted for peggy
      byte[] emptyBody =
          Reference.flaschenpostLayer(
              Fixtures.x25519Public("peggy"),
              Fixtures.kademliaId("peggy"),
              new byte[0],
              Fixtures.counting(0xC1, 12),
              Reference.sha256(Fixtures.ascii("flaschenpost/reference/ephemeral-8")));
      byte[] emptyPacket =
          Reference.flaschenpostPacket(
              packetId++, Fixtures.kademliaId("peggy"), emptyBody, new byte[2048]);
      Reference.Flaschenpost parsedEmpty = Reference.Flaschenpost.parse(emptyPacket);
      assertThat(parsedEmpty.ciphertext()).hasSize(16);
      assertThat(parsedEmpty.decrypt(Fixtures.x25519Private("peggy"))).isEmpty();
      GarlicRouter.handle(peggy.context(), emptyPacket);
      assertThat(Fixtures.takeWritten(bystander)).as("ciphertext of exactly the tag").isEmpty();

      // any other length outside the bounds, whatever follows the length field
      byte[] deliver = deliverPlaintext(ohId, Fixtures.ascii("must never arrive either"));
      byte[] validBody =
          Reference.flaschenpostLayer(
              Fixtures.x25519Public("peggy"),
              Fixtures.kademliaId("peggy"),
              deliver,
              Fixtures.counting(0xC2, 12),
              Reference.sha256(Fixtures.ascii("flaschenpost/reference/ephemeral-9")));
      int maximum = 2048 - PACKET_PREFIX - 12 - 32 - 4;
      for (int length :
          new int[] {15, 1, 0, -1, Integer.MIN_VALUE, maximum + 1, Integer.MAX_VALUE}) {
        byte[] packet =
            Reference.flaschenpostPacket(
                packetId++, Fixtures.kademliaId("peggy"), validBody, new byte[2048]);
        ByteBuffer.wrap(packet).putInt(PACKET_PREFIX + 12 + 32, length);
        GarlicRouter.handle(peggy.context(), packet);
        assertThat(Fixtures.takeWritten(bystander)).as("ciphertext length %s", length).isEmpty();
        assertThat(peggy.mailbox().fetchMessages(OhId.fromBytes(ohId), 10))
            .as("ciphertext length %s", length)
            .isEmpty();
      }

      // control, the floor itself: tag + 1 byte is a layer — an unknown command is dropped quietly,
      // a known one is acted upon (the 1-byte "forward" is too short and dropped as well)
      for (byte command : new byte[] {0x7F, CMD_FORWARD, CMD_DELIVER}) {
        byte[] oneByteBody =
            Reference.flaschenpostLayer(
                Fixtures.x25519Public("peggy"),
                Fixtures.kademliaId("peggy"),
                new byte[] {command},
                Fixtures.counting(0xC3 + command, 12),
                Reference.sha256(Fixtures.ascii("flaschenpost/reference/ephemeral-10")));
        GarlicRouter.handle(
            peggy.context(),
            Reference.flaschenpostPacket(
                packetId++, Fixtures.kademliaId("peggy"), oneByteBody, new byte[2048]));
        assertThat(Fixtures.takeWritten(bystander)).as("one-byte layer %s", command).isEmpty();
      }

      // control, the ceiling itself: the largest ciphertext that fits is peeled and deposited
      byte[] largestPayload = Fixtures.counting(9, maximum - 16 - 1 - 20 - 4);
      byte[] largestBody =
          Reference.flaschenpostLayer(
              Fixtures.x25519Public("peggy"),
              Fixtures.kademliaId("peggy"),
              deliverPlaintext(ohId, largestPayload),
              Fixtures.counting(0xC4, 12),
              Reference.sha256(Fixtures.ascii("flaschenpost/reference/ephemeral-11")));
      assertThat(largestBody).hasSize(2048 - PACKET_PREFIX);
      GarlicRouter.handle(
          peggy.context(),
          Reference.flaschenpostPacket(
              packetId, Fixtures.kademliaId("peggy"), largestBody, new byte[0]));
      List<MailItem> items = peggy.mailbox().fetchMessages(OhId.fromBytes(ohId), 10);
      assertThat(items).hasSize(1);
      assertThat(items.get(0).getPayload().toByteArray()).isEqualTo(largestPayload);
      assertThat(seam.loud()).as("nothing may reach Log.sentry").isEmpty();
    }
  }

  /**
   * The reverse path (the R-ACK and every other reverse garlic): a return path whose first or last
   * hop carries a degenerate X25519 key (see {@link Fixtures#degenerateX25519Keys()}) yields no
   * onion — nothing is sent to the first hop, nothing is thrown, nothing reaches {@code
   * Log.sentry}. A node that encrypted to such a key anyway would send a packet whose layer key
   * anybody can compute; it would show up as a frame for the first hop, as in the control.
   */
  @Test
  @Order(10)
  void aReturnPathWithADegenerateHopKeyYieldsNoReverseGarlic() {
    ServerContext dora = Fixtures.context("dora");
    Peer alicePeer = Fixtures.connect(dora, "alice", 9611);
    try (SentrySeam seam = SentrySeam.open()) {
      for (Map.Entry<String, byte[]> key : Fixtures.degenerateX25519Keys().entrySet()) {
        ReturnPath.Hop degenerateAlice =
            new ReturnPath.Hop(new KademliaId(Fixtures.kademliaId("alice")), key.getValue());
        ReturnPath.Hop degenerateCarol =
            new ReturnPath.Hop(new KademliaId(Fixtures.kademliaId("carol")), key.getValue());
        for (List<ReturnPath.Hop> hops :
            List.of(
                List.of(degenerateAlice, hop("bob"), hop("carol")),
                List.of(hop("alice"), hop("bob"), degenerateCarol))) {
          ReverseGarlic.sendTaggedPayload(
              dora, new ReturnPath(OhId.fromBytes(OH_ID), SESSION_TAG, hops), PAYLOAD);
          assertThat(Fixtures.takeWritten(alicePeer)).as(key.getKey()).isEmpty();
        }
      }

      // control: the honest return path is sent to its first hop
      ReverseGarlic.sendTaggedPayload(
          dora,
          new ReturnPath(
              OhId.fromBytes(OH_ID), SESSION_TAG, List.of(hop("alice"), hop("bob"), hop("carol"))),
          PAYLOAD);
      assertThat(Fixtures.takeFrame(alicePeer, Command.FLASCHENPOST_V2)).hasSize(2048);
      assertThat(seam.loud()).as("nothing may reach Log.sentry").isEmpty();
    }
  }

  /** The seam of the reject cases above sees a real {@code Log.sentry} call. */
  @Test
  @Order(11)
  void theSentrySeamSeesARealLogSentryCall() {
    try (SentrySeam seam = SentrySeam.open()) {
      Log.sentry(new java.security.GeneralSecurityException("control"));
      assertThat(seam.loud()).hasSize(1);
    }
  }
}
