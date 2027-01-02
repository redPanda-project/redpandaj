package im.redpanda.golden;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.ServerContext;
import im.redpanda.transport.ByteBufferPool;
import im.redpanda.transport.ConnectionHandler;
import im.redpanda.transport.ConnectionReaderThread;
import im.redpanda.transport.HandshakeTestSupport;
import im.redpanda.transport.Peer;
import im.redpanda.transport.PeerInHandshake;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * Golden bytes of the plaintext part of the protocol-23 handshake as the node writes it to the
 * socket, over a real loopback connection: alice dialled bob.
 *
 * <ul>
 *   <li>the 30-byte hello {@code [4 magic "k3gV"][1 version 23][1 client type 0][20 KademliaId][4
 *       port]} ({@code ConnectionReaderThread.sendHandshake}), and bob's {@code parseHandshake} of
 *       it, after which bob — who does not know alice — asks for her key: {@code
 *       [REQUEST_PUBLIC_KEY]};
 *   <li>{@code SEND_PUBLIC_KEY} as {@code [1 cmd 2][64 public export]} ({@code
 *       ConnectionReaderThread.sendPublicKeyToPeer});
 *   <li>alice's answer to bob's {@code ACTIVATE_ENCRYPTION} ({@code [1 cmd 3][32 ephemeral X25519
 *       public key]}, built by this test as a peer would): her own {@code ACTIVATE_ENCRYPTION} and
 *       right behind it her first encrypted frame, the {@code PING} ({@code [4 length 29][12 nonce
 *       0][1 cmd 5 + 16 tag]}). This is one selector event of {@code
 *       ConnectionHandler.handlePeerInHandshake}, run through the bridge {@link
 *       HandshakeTestSupport}; bob's side then derives the keys with the public handshake API and
 *       decrypts the PING.
 * </ul>
 *
 * <p>The ephemeral keys are drawn on the test thread under fixed randomness before the event (the
 * key is generated lazily, once): alice's first, then bob's. Nothing may reach {@code Log.sentry}.
 *
 * <p>Production API used: {@code ConnectionReaderThread.sendHandshake / parseHandshake /
 * sendPublicKeyToPeer}, {@code ByteBufferPool.init}, {@code new ConnectionHandler(ServerContext,
 * boolean)}, {@code new PeerInHandshake(String, Peer, SocketChannel) / (String, SocketChannel)},
 * {@code PeerInHandshake.setNodeId / setStatus / setKey / getStatus / getIdentity / getPort /
 * getEphemeralPublicFromUs / setEphemeralPublicFromThem / calculateSharedSecret /
 * activateEncryption / getPeerChiperStreams}, {@code ServerContext.setPort}, {@link
 * HandshakeTestSupport}, plus {@link Fixtures}.
 */
class HandshakeWireGoldenTest {

  @RegisterExtension static final GoldenFile GOLDEN = GoldenFile.open("handshake-wire");

  private static final String SEED = "handshake-wire/alice-dials-bob";
  private static final int ALICE_PORT = 59561;

  private static final byte REQUEST_PUBLIC_KEY = 1;
  private static final byte SEND_PUBLIC_KEY = 2;
  private static final byte ACTIVATE_ENCRYPTION = 3;
  private static final byte PING = 5;

  /** Reads exactly {@code length} bytes from a non-blocking channel, waiting up to 10 s. */
  private static byte[] readExactly(SocketChannel channel, int length) throws Exception {
    ByteBuffer buffer = ByteBuffer.allocate(length);
    long deadline = System.nanoTime() + 10_000_000_000L;
    while (buffer.hasRemaining()) {
      if (channel.read(buffer) < 0 || System.nanoTime() > deadline) {
        throw new AssertionError("expected " + length + " bytes, got " + buffer.position());
      }
      if (buffer.hasRemaining()) {
        Thread.sleep(5);
      }
    }
    return buffer.array();
  }

  /** Nothing more arrives within a short while. */
  private static void assertNothingMore(SocketChannel channel) throws Exception {
    Thread.sleep(100);
    assertThat(channel.read(ByteBuffer.allocate(1))).as("no further bytes").isZero();
  }

  private ConnectionHandler handler;

  @AfterEach
  void closeHandler() {
    if (handler != null) {
      handler.close();
    }
  }

  @Test
  void thePlaintextHandshakeBytesOnTheWire() throws Exception {
    ByteBufferPool.init();
    ServerContext alice = Fixtures.context("alice");
    alice.setPort(ALICE_PORT);
    ServerContext bob = Fixtures.context("bob");

    try (ServerSocketChannel listener = ServerSocketChannel.open();
        Selector selector = Selector.open();
        SentrySeam seam = SentrySeam.open()) {
      listener.bind(new InetSocketAddress("127.0.0.1", 0));
      try (SocketChannel aliceChannel = SocketChannel.open(listener.getLocalAddress());
          SocketChannel bobChannel = listener.accept()) {
        aliceChannel.configureBlocking(false);
        bobChannel.configureBlocking(false);
        PeerInHandshake aliceSide =
            new PeerInHandshake(
                "127.0.0.1",
                new Peer("127.0.0.1", 59558, Fixtures.publicIdentity("bob")),
                aliceChannel);
        PeerInHandshake bobSide = new PeerInHandshake("127.0.0.1", bobChannel);

        // --- hello: alice -> bob, parsed by bob ---
        ConnectionReaderThread.sendHandshake(alice, aliceSide);
        byte[] hello = readExactly(bobChannel, 30);
        GOLDEN.bytes("hello.alice", hello);
        assertThat(hello)
            .isEqualTo(
                ByteBuffer.allocate(30)
                    .put("k3gV".getBytes(StandardCharsets.US_ASCII))
                    .put((byte) 23)
                    .put((byte) 0)
                    .put(Fixtures.kademliaId("alice"))
                    .putInt(ALICE_PORT)
                    .array());
        assertThat(ConnectionReaderThread.parseHandshake(bob, bobSide, ByteBuffer.wrap(hello)))
            .isTrue();
        assertThat(bobSide.getIdentity().getBytes()).isEqualTo(Fixtures.kademliaId("alice"));
        assertThat(bobSide.getPort()).isEqualTo(ALICE_PORT);
        // bob does not know alice's key yet and asks for it
        assertThat(bobSide.getStatus()).isEqualTo(1);
        byte[] request = readExactly(aliceChannel, 1);
        GOLDEN.bytes("request-public-key.bob", request);
        assertThat(request).containsExactly(REQUEST_PUBLIC_KEY);

        // --- SEND_PUBLIC_KEY: alice -> bob ---
        ConnectionReaderThread.sendPublicKeyToPeer(alice, aliceSide);
        byte[] sendPublicKey = readExactly(bobChannel, 65);
        GOLDEN.bytes("send-public-key.alice", sendPublicKey);
        assertThat(sendPublicKey)
            .isEqualTo(
                Reference.concat(new byte[] {SEND_PUBLIC_KEY}, Fixtures.publicExport("alice")));
        assertNothingMore(bobChannel);

        // --- ACTIVATE_ENCRYPTION and the first PING: one read event on alice's side ---
        aliceSide.setNodeId(Fixtures.publicIdentity("bob"));
        aliceSide.setStatus(-1); // she has bob's key: waiting for the encryption switch
        bobSide.setNodeId(Fixtures.publicIdentity("alice"));
        byte[] aliceEphemeral;
        byte[] bobEphemeral;
        try (GoldenRandom.Session session = GoldenRandom.activate(SEED)) {
          aliceEphemeral = aliceSide.getEphemeralPublicFromUs();
          bobEphemeral = bobSide.getEphemeralPublicFromUs();
          assertThat(session.bytesDrawn()).isEqualTo(64);
        }
        assertThat(aliceEphemeral)
            .isEqualTo(Reference.x25519Public(GoldenRandom.streamBytes(SEED, 0, 32)));
        assertThat(bobEphemeral)
            .isEqualTo(Reference.x25519Public(GoldenRandom.streamBytes(SEED, 32, 32)));

        handler = new ConnectionHandler(alice, false);
        SelectionKey key = aliceChannel.register(selector, SelectionKey.OP_READ, aliceSide);
        aliceSide.setKey(key);
        bobChannel.write(
            ByteBuffer.wrap(Reference.concat(new byte[] {ACTIVATE_ENCRYPTION}, bobEphemeral)));
        assertThat(selector.select(10_000)).as("alice's channel becomes readable").isPositive();
        selector.selectedKeys().clear();
        HandshakeTestSupport.handleHandshakeEvent(handler, key);

        byte[] activate = readExactly(bobChannel, 33);
        GOLDEN.bytes("activate-encryption.alice", activate);
        assertThat(activate)
            .isEqualTo(Reference.concat(new byte[] {ACTIVATE_ENCRYPTION}, aliceEphemeral));
        byte[] ping = readExactly(bobChannel, 4 + 12 + 1 + 16);
        GOLDEN.bytes("first-ping.alice", ping);
        assertNothingMore(bobChannel);
        assertThat(aliceSide.isEncryptionActive()).isTrue();

        // bob derives the keys from what he received and opens the PING
        bobSide.setEphemeralPublicFromThem(Arrays.copyOfRange(activate, 1, 33));
        bobSide.calculateSharedSecret(bob);
        bobSide.activateEncryption();
        ByteBuffer plaintext = ByteBuffer.allocate(64);
        bobSide.getPeerChiperStreams().decrypt(ByteBuffer.wrap(ping), plaintext);
        assertThat(Arrays.copyOf(plaintext.array(), plaintext.position())).containsExactly(PING);

        assertThat(seam.loud()).as("nothing may reach Log.sentry").isEmpty();
        handler.removePeerInHandshake(aliceSide);
        key.cancel();
      }
    }
  }
}
