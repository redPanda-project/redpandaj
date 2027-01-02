package im.redpanda.golden;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.ServerContext;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.NodeId;
import im.redpanda.routing.graph.NodeStore;
import im.redpanda.transport.ByteBufferPool;
import im.redpanda.transport.ConnectionHandler;
import im.redpanda.transport.HandshakeTestSupport;
import im.redpanda.transport.Peer;
import im.redpanda.transport.PeerInHandshake;
import java.io.ByteArrayOutputStream;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.util.Arrays;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * Golden bytes and outcomes of the <b>receiving</b> side of the protocol-23 handshake: bob accepted
 * a connection and every byte the far side sends goes through {@code
 * ConnectionHandler.handlePeerInHandshake}, one selector event per write, via the bridge {@link
 * HandshakeTestSupport}. The far side is played by the test with raw bytes. (The sending side is
 * pinned by {@link HandshakeWireGoldenTest}.)
 *
 * <ul>
 *   <li>the hello {@code [k3gV][23][0][20 KademliaId][4 port]}: bob answers {@code
 *       [REQUEST_PUBLIC_KEY]} (status 1);
 *   <li>{@code [SEND_PUBLIC_KEY][64 export]} whose KademliaId matches the hello: bob takes the key
 *       (status -1, the handshake's and the peer's NodeId are alice's) and writes his own {@code
 *       [ACTIVATE_ENCRYPTION][32 ephemeral X25519 key]}, drawn under fixed randomness;
 *   <li>{@code [ACTIVATE_ENCRYPTION][32]} of the far side: bob derives the keys and writes his
 *       first encrypted frame, the {@code PING}; the far side's first frame (a {@code PING}) then
 *       moves the connection out of the handshake into bob's peer list — in a read of its own, or
 *       coalesced with the {@code ACTIVATE_ENCRYPTION} in the same read ({@code
 *       handleFirstEncryptedCommand} on the leftover bytes, REDPANDAJ-2DS);
 *   <li>refused keys, each with its outcome pinned as text (status, channel, what bob wrote, the
 *       handshake's NodeId) and nothing reaching {@code Log.sentry}: the valid key of another
 *       identity (KademliaId mismatch), small-order Ed25519 keys, a small-order key whose
 *       KademliaId the hello announced, non-canonical encodings.
 * </ul>
 *
 * <p>Production API used, beyond {@link HandshakeWireGoldenTest}'s: {@code
 * ConnectionHandler.addPeerInHandshake / peerInHandshakes}, {@code PeerInHandshake.getNodeId /
 * getPeer / isEncryptionActive}, {@code Peer.getNodeId / isConnected}, {@code ServerContext
 * .getPeerList().get(KademliaId) / setNodeStore}, {@code NodeStore.buildWithMemoryCacheOnly /
 * close}, {@code NodeId.importPublic / exportPublic / hasKey / getKademliaId / equals}, {@code
 * KademliaId.getBytes / new KademliaId(byte[])}.
 */
class HandshakeReceiveGoldenTest {

  @RegisterExtension static final GoldenFile GOLDEN = GoldenFile.open("handshake-receive");

  private static final String SEED = "handshake-receive/";
  private static final int ALICE_PORT = 59561;

  private static final byte REQUEST_PUBLIC_KEY = 1;
  private static final byte SEND_PUBLIC_KEY = 2;
  private static final byte ACTIVATE_ENCRYPTION = 3;
  private static final byte PING = 5;

  /** Small-order Ed25519 points: the neutral element and a point of order 8 (canonical). */
  private static final byte[] ED25519_IDENTITY =
      Fixtures.hex("0100000000000000000000000000000000000000000000000000000000000000");

  private static final byte[] ED25519_ORDER_8 =
      Fixtures.hex("c7176a703d4dd84fba3c0b760d10670f2a2053fa2c39ccc64ec7fd7792ac037a");

  /** Non-canonical encodings: y = p (the order-4 point y = 0), and all bits set (y = 2^255 - 1). */
  private static final byte[] ED25519_Y_P =
      Fixtures.hex("edffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f");

  private static final byte[] ED25519_ALL_FF =
      Fixtures.hex("ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff");

  /** The hello a node with this KademliaId and {@link #ALICE_PORT} sends. */
  private static byte[] hello(byte[] kademliaId) {
    return ByteBuffer.allocate(30)
        .put(Fixtures.ascii("k3gV"))
        .put((byte) 23)
        .put((byte) 0)
        .put(kademliaId)
        .putInt(ALICE_PORT)
        .array();
  }

  private static byte[] sendPublicKey(byte[] export) {
    return Reference.concat(new byte[] {SEND_PUBLIC_KEY}, export);
  }

  /** Bob, who accepted a loopback connection; the test holds the far end. */
  private static final class Bob implements AutoCloseable {
    final ServerContext context = Fixtures.context("bob");
    final NodeStore nodeStore;
    final ConnectionHandler handler;
    final ServerSocketChannel listener;
    final Selector selector;
    final SocketChannel far;
    final SocketChannel channel;
    final PeerInHandshake side;
    final SelectionKey key;
    final SentrySeam seam;

    Bob() throws Exception {
      ByteBufferPool.init();
      nodeStore = NodeStore.buildWithMemoryCacheOnly(context);
      context.setNodeStore(nodeStore);
      handler = new ConnectionHandler(context, false);
      listener = ServerSocketChannel.open();
      listener.bind(new InetSocketAddress("127.0.0.1", 0));
      selector = Selector.open();
      far = SocketChannel.open(listener.getLocalAddress());
      channel = listener.accept();
      far.configureBlocking(false);
      channel.configureBlocking(false);
      side = new PeerInHandshake("127.0.0.1", channel);
      key = channel.register(selector, SelectionKey.OP_READ, side);
      side.setKey(key);
      handler.addPeerInHandshake(side);
      seam = SentrySeam.open();
    }

    /** The far side writes {@code parts} in one write; bob handles the one read event. */
    void receive(byte[]... parts) throws Exception {
      ByteBuffer bytes = ByteBuffer.wrap(Reference.concat(parts));
      while (bytes.hasRemaining()) {
        far.write(bytes);
      }
      assertThat(selector.select(10_000)).as("bob's channel becomes readable").isPositive();
      selector.selectedKeys().clear();
      HandshakeTestSupport.handleHandshakeEvent(handler, key);
    }

    /** Exactly {@code length} bytes bob wrote, waiting up to 10 s. */
    byte[] written(int length) throws Exception {
      ByteBuffer buffer = ByteBuffer.allocate(length);
      long deadline = System.nanoTime() + 10_000_000_000L;
      while (buffer.hasRemaining()) {
        if (far.read(buffer) < 0 || System.nanoTime() > deadline) {
          throw new AssertionError("expected " + length + " bytes, got " + buffer.position());
        }
        if (buffer.hasRemaining()) {
          Thread.sleep(5);
        }
      }
      return buffer.array();
    }

    /** What else bob wrote within a short while: hex or {@code -}, then {@code +eof} if closed. */
    String rest() throws Exception {
      Thread.sleep(100);
      ByteArrayOutputStream out = new ByteArrayOutputStream();
      ByteBuffer buffer = ByteBuffer.allocate(256);
      int read;
      while ((read = far.read(buffer)) > 0) {
        out.write(buffer.array(), 0, read);
        buffer.clear();
      }
      String bytes = out.size() == 0 ? "-" : Fixtures.hex(out.toByteArray());
      return read < 0 ? bytes + "+eof" : bytes;
    }

    boolean inHandshake() {
      return handler.peerInHandshakes.contains(side);
    }

    @Override
    public void close() throws Exception {
      try {
        assertThat(seam.loud()).as("nothing may reach Log.sentry").isEmpty();
      } finally {
        seam.close();
        handler.removePeerInHandshake(side);
        key.cancel();
        handler.close();
        far.close();
        channel.close();
        selector.close();
        listener.close();
        nodeStore.close();
      }
    }
  }

  private static String describe(NodeId nodeId) {
    if (nodeId == null) {
      return "none";
    }
    if (nodeId.hasKey()) {
      return "key:" + Fixtures.hex(nodeId.exportPublic());
    }
    return "id-only:" + Fixtures.hex(nodeId.getKademliaId().getBytes());
  }

  /** Whether {@code NodeId.importPublic} takes the export, and the KademliaId it derives. */
  private static String importOutcome(byte[] export) {
    try {
      return "accepted:" + Fixtures.hex(NodeId.importPublic(export).getKademliaId().getBytes());
    } catch (IllegalArgumentException e) {
      return "rejected";
    }
  }

  /**
   * Hello, then {@code SEND_PUBLIC_KEY} with alice's export, under the fixed randomness of {@code
   * SEED + name}; returns bob's ACTIVATE_ENCRYPTION.
   */
  private static byte[] bobTakesAlicesKey(Bob bob, GoldenRandom.Session session, String name)
      throws Exception {
    bob.receive(hello(Fixtures.kademliaId("alice")));
    assertThat(bob.side.getStatus()).isEqualTo(1);
    byte[] request = bob.written(1);
    GOLDEN.bytes(name + ".request-public-key.bob", request);
    assertThat(request).containsExactly(REQUEST_PUBLIC_KEY);
    assertThat(describe(bob.side.getNodeId()))
        .isEqualTo("id-only:" + Fixtures.hex(Fixtures.kademliaId("alice")));

    bob.receive(sendPublicKey(Fixtures.publicExport("alice")));
    assertThat(session.bytesDrawn()).as("bob's ephemeral key, nothing else").isEqualTo(32);
    assertThat(bob.side.getStatus()).isEqualTo(-1);
    assertThat(bob.side.getNodeId()).isEqualTo(Fixtures.publicIdentity("alice"));
    assertThat(bob.side.getPeer().getNodeId()).isEqualTo(Fixtures.publicIdentity("alice"));
    assertThat(bob.side.isEncryptionActive()).isFalse();
    byte[] activate = bob.written(33);
    GOLDEN.bytes(name + ".activate-encryption.bob", activate);
    assertThat(activate)
        .isEqualTo(
            Reference.concat(
                new byte[] {ACTIVATE_ENCRYPTION},
                Reference.x25519Public(GoldenRandom.streamBytes(SEED + name, 0, 32))));
    return activate;
  }

  @Test
  void bobTakesTheKeyThatMatchesTheHelloAndAnswersWithHisEphemeralKey() throws Exception {
    try (Bob bob = new Bob();
        GoldenRandom.Session session = GoldenRandom.activate(SEED + "accept")) {
      bobTakesAlicesKey(bob, session, "accept");
      assertThat(bob.rest()).isEqualTo("-");
      assertThat(bob.channel.isOpen()).isTrue();
      assertThat(bob.inHandshake()).isTrue();
    }
  }

  @Test
  void activateEncryptionAndTheFirstPingInSeparateReads() throws Exception {
    activateAndFirstPing("separate", false);
  }

  @Test
  void activateEncryptionCoalescedWithTheFirstPing() throws Exception {
    activateAndFirstPing("coalesced", true);
  }

  private static void activateAndFirstPing(String name, boolean coalesced) throws Exception {
    ServerContext alice = Fixtures.context("alice");
    try (Bob bob = new Bob()) {
      PeerInHandshake aliceSide =
          new PeerInHandshake(
              "127.0.0.1", new Peer("127.0.0.1", 59558, Fixtures.publicIdentity("bob")), bob.far);
      aliceSide.setNodeId(Fixtures.publicIdentity("bob"));
      byte[] bobActivate;
      byte[] aliceEphemeral;
      try (GoldenRandom.Session session = GoldenRandom.activate(SEED + name)) {
        bobActivate = bobTakesAlicesKey(bob, session, name);
        aliceEphemeral = aliceSide.getEphemeralPublicFromUs();
        assertThat(session.bytesDrawn()).isEqualTo(64);
      }
      assertThat(aliceEphemeral)
          .isEqualTo(Reference.x25519Public(GoldenRandom.streamBytes(SEED + name, 32, 32)));
      aliceSide.setEphemeralPublicFromThem(Arrays.copyOfRange(bobActivate, 1, 33));
      aliceSide.calculateSharedSecret(alice);
      aliceSide.activateEncryption();
      ByteBuffer alicePing = ByteBuffer.allocate(64);
      aliceSide.getPeerChiperStreams().encrypt(ByteBuffer.wrap(new byte[] {PING}), alicePing);
      byte[] alicePingFrame = Arrays.copyOf(alicePing.array(), alicePing.position());
      assertThat(alicePingFrame).hasSize(4 + 12 + 1 + 16);
      byte[] aliceActivate = Reference.concat(new byte[] {ACTIVATE_ENCRYPTION}, aliceEphemeral);

      if (coalesced) {
        bob.receive(aliceActivate, alicePingFrame);
      } else {
        bob.receive(aliceActivate);
      }
      assertThat(bob.side.isEncryptionActive()).isTrue();
      byte[] bobPing = bob.written(4 + 12 + 1 + 16);
      GOLDEN.bytes(name + ".first-ping.bob", bobPing);
      ByteBuffer plaintext = ByteBuffer.allocate(64);
      aliceSide.getPeerChiperStreams().decrypt(ByteBuffer.wrap(bobPing), plaintext);
      assertThat(Arrays.copyOf(plaintext.array(), plaintext.position())).containsExactly(PING);

      if (!coalesced) {
        assertThat(bob.inHandshake()).as("waits for alice's first frame").isTrue();
        assertThat(bob.key.attachment()).isSameAs(bob.side);
        bob.receive(alicePingFrame);
      }

      // alice's PING moved the connection out of the handshake to the peer in bob's list
      assertThat(bob.inHandshake()).isFalse();
      Peer peer = bob.context.getPeerList().get(new KademliaId(Fixtures.kademliaId("alice")));
      assertThat(peer).isNotNull();
      assertThat(bob.key.attachment()).isSameAs(peer);
      assertThat(peer.isConnected()).isTrue();
      assertThat(peer.getNodeId()).isEqualTo(Fixtures.publicIdentity("alice"));
      assertThat(bob.channel.isOpen()).isTrue();
      assertThat(bob.rest()).isEqualTo("-");
    }
  }

  /**
   * The hello announces {@code helloKademliaId}, then {@code SEND_PUBLIC_KEY} carries {@code
   * export}; pins what {@code NodeId.importPublic} makes of the export and what bob did.
   */
  private static void refused(String name, byte[] helloKademliaId, byte[] export) throws Exception {
    GOLDEN.text(name + ".import", importOutcome(export));
    try (Bob bob = new Bob();
        GoldenRandom.Session session = GoldenRandom.activate(SEED + name)) {
      bob.receive(hello(helloKademliaId));
      assertThat(bob.side.getStatus()).isEqualTo(1);
      assertThat(bob.written(1)).containsExactly(REQUEST_PUBLIC_KEY);

      bob.receive(sendPublicKey(export));
      String outcome =
          "status="
              + bob.side.getStatus()
              + " channel-open="
              + bob.channel.isOpen()
              + " key-valid="
              + bob.key.isValid()
              + " in-handshake="
              + bob.inHandshake()
              + " random-bytes="
              + session.bytesDrawn()
              + " bob-wrote="
              + bob.rest()
              + " node-id="
              + describe(bob.side.getNodeId());
      GOLDEN.text(name + ".outcome", outcome);
    }
  }

  @Test
  void theValidKeyOfAnotherIdentity() throws Exception {
    refused("other-identity", Fixtures.kademliaId("alice"), Fixtures.publicExport("mallory"));
  }

  @Test
  void smallOrderVerifyKeys() throws Exception {
    byte[] x25519 = Fixtures.x25519Public("alice");
    refused(
        "small-order-identity",
        Fixtures.kademliaId("alice"),
        Reference.concat(ED25519_IDENTITY, x25519));
    refused(
        "small-order-8", Fixtures.kademliaId("alice"), Reference.concat(ED25519_ORDER_8, x25519));
  }

  @Test
  void aSmallOrderVerifyKeyThatTheHelloAnnounced() throws Exception {
    byte[] x25519 = Fixtures.x25519Public("alice");
    byte[] ownId = Arrays.copyOf(Reference.sha256(ED25519_ORDER_8), 20);
    refused("small-order-8-own-hello", ownId, Reference.concat(ED25519_ORDER_8, x25519));
  }

  @Test
  void nonCanonicalVerifyKeys() throws Exception {
    byte[] x25519 = Fixtures.x25519Public("alice");
    refused(
        "non-canonical-y-p", Fixtures.kademliaId("alice"), Reference.concat(ED25519_Y_P, x25519));
    refused(
        "non-canonical-all-ff",
        Fixtures.kademliaId("alice"),
        Reference.concat(ED25519_ALL_FF, x25519));
  }
}
