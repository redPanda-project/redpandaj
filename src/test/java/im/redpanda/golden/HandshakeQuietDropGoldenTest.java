package im.redpanda.golden;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.ServerContext;
import im.redpanda.identity.KademliaId;
import im.redpanda.transport.ByteBufferPool;
import im.redpanda.transport.ConnectionHandler;
import im.redpanda.transport.HandshakeTestSupport;
import im.redpanda.transport.Peer;
import im.redpanda.transport.PeerChiperStreams;
import im.redpanda.transport.PeerInHandshake;
import java.io.ByteArrayOutputStream;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.util.Arrays;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * Outcomes of the quiet drop in {@code ConnectionHandler.handlePeerInHandshake}: a {@code
 * PeerProtocolException} raised while the connection is still in the handshake is hostile-network
 * noise (REDPANDAJ-2DX), so the handler cancels the key and closes the channel <b>without</b>
 * reporting to Sentry. Raised by
 *
 * <ul>
 *   <li>a degenerate ephemeral X25519 key in the far side's {@code [ACTIVATE_ENCRYPTION][32]}
 *       ({@link Fixtures#degenerateX25519Keys()}: zero, small order, non-canonical), on the
 *       accepting side (bob, after hello and {@code SEND_PUBLIC_KEY}) and on the dialling side
 *       (alice, who writes her own {@code ACTIVATE_ENCRYPTION} first, in the same event);
 *   <li>a bad first GCM frame after a valid key exchange: a flipped tag bit, the frame of counter 1
 *       instead of 0, a length field below the minimum or above the maximum, scanner garbage — in a
 *       read of its own on both sides, and coalesced with the {@code ACTIVATE_ENCRYPTION} on the
 *       accepting side (REDPANDAJ-2DS path).
 * </ul>
 *
 * <p>Each outcome is pinned as text (status, channel open, key valid, still in the handshake list,
 * encryption active, session keys derived, random bytes drawn, every byte the node wrote after the
 * steps the test consumed, {@code +eof} for the closed channel). The connection never reaches the
 * peer list, and nothing reaches {@code Log.sentry}: the bridge {@link HandshakeTestSupport} runs
 * the handler synchronously on the test thread, which is the thread {@link SentrySeam} watches.
 *
 * <p>Production API used: as {@link HandshakeReceiveGoldenTest}, plus {@code
 * PeerInHandshake.setStatus}.
 */
class HandshakeQuietDropGoldenTest {

  @RegisterExtension static final GoldenFile GOLDEN = GoldenFile.open("handshake-quiet-drop");

  private static final String SEED = "handshake-quiet-drop/";
  private static final int ALICE_PORT = 59561;

  private static final byte REQUEST_PUBLIC_KEY = 1;
  private static final byte SEND_PUBLIC_KEY = 2;
  private static final byte ACTIVATE_ENCRYPTION = 3;
  private static final byte PING = 5;
  private static final int PING_FRAME_LENGTH = 4 + 12 + 1 + 16;
  private static final int MAX_FRAME_PAYLOAD = 12 + 32 * 1024 + 16;

  /** Builds the far side's bad first frame with its (valid) session keys. */
  @FunctionalInterface
  private interface BadFrame {
    byte[] build(PeerChiperStreams far);
  }

  private static byte[] encrypt(PeerChiperStreams streams, byte command) {
    ByteBuffer out = ByteBuffer.allocate(64);
    streams.encrypt(ByteBuffer.wrap(new byte[] {command}), out);
    return Arrays.copyOf(out.array(), out.position());
  }

  private static final Map<String, BadFrame> BAD_FRAMES =
      Map.of(
          "tag-flipped",
          far -> {
            byte[] frame = encrypt(far, PING);
            frame[frame.length - 1] ^= 1;
            return frame;
          },
          "counter-1",
          far -> {
            encrypt(far, PING);
            return encrypt(far, PING);
          },
          "length-zero",
          far -> new byte[4],
          "length-above-maximum",
          far -> ByteBuffer.allocate(4).putInt(MAX_FRAME_PAYLOAD + 1).array(),
          "garbage",
          far -> Fixtures.counting(0, PING_FRAME_LENGTH));

  /**
   * The node under test with a handshaking connection; the test plays the far side. No {@code
   * NodeStore}: no drop path gets as far as {@code setupConnection}, and an access to the missing
   * store would end in the generic catch, i.e. in {@code Log.sentry}, which the seam reports. (A
   * memory-only {@code NodeStore} per case also risked a hang in {@code NodeStore.close}: MapDB's
   * {@code HTreeMap.close} holds the segment locks while {@code DB.close} waits for the expiry
   * executor, whose task waits for one of those locks.)
   */
  private static final class Node implements AutoCloseable {
    final boolean dialled;
    final ServerContext context;
    final ServerContext farContext;
    final ConnectionHandler handler;
    final ServerSocketChannel listener;
    final Selector selector;
    final SocketChannel far;
    final SocketChannel channel;
    final PeerInHandshake side;
    final PeerInHandshake farSide;
    final SelectionKey key;
    final SentrySeam seam;

    /** {@code dialled}: the node is alice, who dialled bob; otherwise bob, who accepted alice. */
    Node(boolean dialled) throws Exception {
      this.dialled = dialled;
      ByteBufferPool.init();
      context = Fixtures.context(dialled ? "alice" : "bob");
      farContext = Fixtures.context(dialled ? "bob" : "alice");
      handler = new ConnectionHandler(context, false);
      listener = ServerSocketChannel.open();
      listener.bind(new InetSocketAddress("127.0.0.1", 0));
      selector = Selector.open();
      far = SocketChannel.open(listener.getLocalAddress());
      channel = listener.accept();
      far.configureBlocking(false);
      channel.configureBlocking(false);
      if (dialled) {
        // alice has bob's key and waits for the encryption switch (as HandshakeWireGoldenTest)
        side = new PeerInHandshake("127.0.0.1", dialledBob(), channel);
        side.setNodeId(Fixtures.publicIdentity("bob"));
        side.setStatus(-1);
        farSide = new PeerInHandshake("127.0.0.1", far);
        farSide.setNodeId(Fixtures.publicIdentity("alice"));
      } else {
        side = new PeerInHandshake("127.0.0.1", channel);
        farSide = new PeerInHandshake("127.0.0.1", dialledBob(), far);
        farSide.setNodeId(Fixtures.publicIdentity("bob"));
      }
      key = channel.register(selector, SelectionKey.OP_READ, side);
      side.setKey(key);
      handler.addPeerInHandshake(side);
      seam = SentrySeam.open();
    }

    private static Peer dialledBob() {
      return new Peer("127.0.0.1", 59558, Fixtures.publicIdentity("bob"));
    }

    /** The far side writes {@code parts} in one write; the node handles the one read event. */
    void receive(byte[]... parts) throws Exception {
      ByteBuffer bytes = ByteBuffer.wrap(Reference.concat(parts));
      while (bytes.hasRemaining()) {
        far.write(bytes);
      }
      assertThat(selector.select(10_000)).as("the node's channel becomes readable").isPositive();
      selector.selectedKeys().clear();
      HandshakeTestSupport.handleHandshakeEvent(handler, key);
    }

    /** Exactly {@code length} bytes the node wrote, waiting up to 10 s. */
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

    /** What else the node wrote within a short while: hex or {@code -}, {@code +eof} if closed. */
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

    /**
     * Accepting side only: hello and {@code SEND_PUBLIC_KEY} of alice; bob asks for the key, takes
     * it and writes his {@code ACTIVATE_ENCRYPTION}, which is returned.
     */
    byte[] bobTakesAlicesKey() throws Exception {
      receive(
          ByteBuffer.allocate(30)
              .put(Fixtures.ascii("k3gV"))
              .put((byte) 23)
              .put((byte) 0)
              .put(Fixtures.kademliaId("alice"))
              .putInt(ALICE_PORT)
              .array());
      assertThat(side.getStatus()).isEqualTo(1);
      assertThat(written(1)).containsExactly(REQUEST_PUBLIC_KEY);
      receive(Reference.concat(new byte[] {SEND_PUBLIC_KEY}, Fixtures.publicExport("alice")));
      assertThat(side.getStatus()).isEqualTo(-1);
      byte[] activate = written(33);
      assertThat(activate[0]).isEqualTo(ACTIVATE_ENCRYPTION);
      return activate;
    }

    String outcome(GoldenRandom.Session session) throws Exception {
      Peer peer =
          context.getPeerList().get(new KademliaId(Fixtures.kademliaId(dialled ? "bob" : "alice")));
      assertThat(peer == null || !peer.isConnected()).as("never a connected peer").isTrue();
      assertThat(key.attachment()).as("the key still carries the handshake").isSameAs(side);
      return "status="
          + side.getStatus()
          + " channel-open="
          + channel.isOpen()
          + " key-valid="
          + key.isValid()
          + " in-handshake="
          + handler.peerInHandshakes.contains(side)
          + " encryption-active="
          + side.isEncryptionActive()
          + " session-keys="
          + (side.getPeerChiperStreams() != null)
          + " random-bytes="
          + session.bytesDrawn()
          + " wrote="
          + rest();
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
      }
    }
  }

  private static byte[] activate(byte[] ephemeral) {
    return Reference.concat(new byte[] {ACTIVATE_ENCRYPTION}, ephemeral);
  }

  private static void degenerate(boolean dialled, String keyName, byte[] degenerateKey)
      throws Exception {
    String name = "degenerate-" + keyName + (dialled ? ".dialled" : ".accepted");
    try (Node node = new Node(dialled);
        GoldenRandom.Session session = GoldenRandom.activate(SEED + name)) {
      if (!dialled) {
        node.bobTakesAlicesKey();
      }
      node.receive(activate(degenerateKey));
      String outcome = node.outcome(session);
      assertThat(node.channel.isOpen()).as(name).isFalse();
      assertThat(node.side.getPeerChiperStreams()).as(name + ": no session keys").isNull();
      if (dialled) {
        // alice answered with her own ACTIVATE_ENCRYPTION before she derived the keys
        byte[] aliceActivate =
            activate(Reference.x25519Public(GoldenRandom.streamBytes(SEED + name, 0, 32)));
        assertThat(outcome).endsWith(" wrote=" + Fixtures.hex(aliceActivate) + "+eof");
      }
      GOLDEN.text(name + ".outcome", outcome);
    }
  }

  @Test
  void aDegenerateEphemeralKeyDropsTheHandshakeQuietly() throws Exception {
    for (Map.Entry<String, byte[]> key : Fixtures.degenerateX25519Keys().entrySet()) {
      degenerate(false, key.getKey(), key.getValue());
      degenerate(true, key.getKey(), key.getValue());
    }
  }

  private static void badFirstFrame(boolean dialled, boolean coalesced, String frameName)
      throws Exception {
    String name =
        "first-frame-"
            + frameName
            + (dialled ? ".dialled" : coalesced ? ".accepted-coalesced" : ".accepted");
    try (Node node = new Node(dialled);
        GoldenRandom.Session session = GoldenRandom.activate(SEED + name)) {
      byte[] farActivate;
      if (dialled) {
        farActivate = activate(node.farSide.getEphemeralPublicFromUs());
        node.receive(farActivate);
        byte[] aliceActivate = node.written(33);
        node.farSide.setEphemeralPublicFromThem(Arrays.copyOfRange(aliceActivate, 1, 33));
      } else {
        byte[] bobActivate = node.bobTakesAlicesKey();
        farActivate = activate(node.farSide.getEphemeralPublicFromUs());
        node.farSide.setEphemeralPublicFromThem(Arrays.copyOfRange(bobActivate, 1, 33));
      }
      node.farSide.calculateSharedSecret(node.farContext);
      node.farSide.activateEncryption();
      PeerChiperStreams far = node.farSide.getPeerChiperStreams();
      byte[] frame = BAD_FRAMES.get(frameName).build(far);

      if (coalesced) {
        node.receive(farActivate, frame);
      } else {
        if (!dialled) {
          node.receive(farActivate);
        }
        // the node's first PING opens with the far side's keys: the key exchange was valid
        ByteBuffer plaintext = ByteBuffer.allocate(64);
        far.decrypt(ByteBuffer.wrap(node.written(PING_FRAME_LENGTH)), plaintext);
        assertThat(Arrays.copyOf(plaintext.array(), plaintext.position())).containsExactly(PING);
        assertThat(node.channel.isOpen()).isTrue();
        node.receive(frame);
      }
      String outcome = node.outcome(session);
      assertThat(node.channel.isOpen()).as(name).isFalse();
      GOLDEN.text(name + ".outcome", outcome);
    }
  }

  @Test
  void aBadFirstFrameOnTheAcceptingSideDropsTheHandshakeQuietly() throws Exception {
    for (String frame : BAD_FRAMES.keySet()) {
      badFirstFrame(false, false, frame);
    }
  }

  @Test
  void aBadFirstFrameCoalescedWithActivateEncryptionDropsTheHandshakeQuietly() throws Exception {
    for (String frame : BAD_FRAMES.keySet()) {
      badFirstFrame(false, true, frame);
    }
  }

  @Test
  void aBadFirstFrameOnTheDiallingSideDropsTheHandshakeQuietly() throws Exception {
    for (String frame : BAD_FRAMES.keySet()) {
      badFirstFrame(true, false, frame);
    }
  }
}
