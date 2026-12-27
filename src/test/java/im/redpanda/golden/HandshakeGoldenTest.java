package im.redpanda.golden;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import im.redpanda.core.ServerContext;
import im.redpanda.transport.Peer;
import im.redpanda.transport.PeerInHandshake;
import im.redpanda.transport.PeerProtocolException;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import java.util.Arrays;
import java.util.Map;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * Golden bytes of the protocol-23 transport handshake between two fixed identities under fixed
 * randomness: the ephemeral X25519 public keys both sides put into ACTIVATE_ENCRYPTION, the two
 * per-direction AES-256-GCM keys, and the first encrypted frames of both directions.
 *
 * <p>The session keys are not observable through byte-level API; they are pinned through {@link
 * Reference}: the test derives them independently ({@code HKDF-SHA-256(X25519(eph, eph), salt =
 * smaller/larger verify key, info = "tcp-client"/"tcp-server")}), pins them, and proves that the
 * frames the node produces are byte-identical to frames encrypted with exactly those keys.
 *
 * <p>Production API used: {@code new PeerInHandshake(String, Peer, SocketChannel)} (we dialled),
 * {@code new PeerInHandshake(String, SocketChannel)} (we accepted), {@code setNodeId(NodeId)},
 * {@code getEphemeralPublicFromUs()}, {@code setEphemeralPublicFromThem(byte[])}, {@code
 * calculateSharedSecret(ServerContext)}, {@code activateEncryption()}, {@code
 * getPeerChiperStreams()} and on the result {@code PeerChiperStreams.encrypt(ByteBuffer,
 * ByteBuffer) / decrypt(ByteBuffer, ByteBuffer)}; {@code new Peer(String, int, NodeId)}, {@code
 * ServerContext.setNodeId}.
 */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class HandshakeGoldenTest {

  @RegisterExtension static final GoldenFile GOLDEN = GoldenFile.open("handshake");

  /** Values added in review round 1 (J0-1); {@code handshake.golden} itself stays untouched. */
  @RegisterExtension
  static final GoldenFile GOLDEN_KEY_ORDER = GoldenFile.open("handshake-key-order");

  private static final byte[] FIRST_FROM_CLIENT = Fixtures.ascii("first frame, client to server");
  private static final byte[] SECOND_FROM_CLIENT = Fixtures.counting(0, 300);
  private static final byte[] FIRST_FROM_SERVER = Fixtures.ascii("first frame, server to client");
  private static final byte[] SECOND_FROM_SERVER = new byte[] {0x05};

  /** Both ends of one connection after the key exchange. */
  private record Connection(
      PeerInHandshake client,
      PeerInHandshake server,
      byte[] clientEphemeralPublic,
      byte[] serverEphemeralPublic,
      long randomBytesDrawn) {}

  /**
   * Runs the key exchange the way the selector thread does: {@code clientName} dialled {@code
   * serverName}; both sides know the other's public NodeId. The client's ephemeral key is drawn
   * first.
   */
  private static Connection connect(String seed, String clientName, String serverName)
      throws Exception {
    ServerContext clientContext = Fixtures.context(clientName);
    ServerContext serverContext = Fixtures.context(serverName);
    try (SocketChannel clientChannel = SocketChannel.open();
        SocketChannel serverChannel = SocketChannel.open()) {
      Peer dialled = new Peer("127.0.0.1", 59558, Fixtures.publicIdentity(serverName));
      PeerInHandshake client = new PeerInHandshake("127.0.0.1", dialled, clientChannel);
      client.setNodeId(Fixtures.publicIdentity(serverName));
      PeerInHandshake server = new PeerInHandshake("127.0.0.1", serverChannel);
      server.setNodeId(Fixtures.publicIdentity(clientName));

      byte[] clientEphemeralPublic;
      byte[] serverEphemeralPublic;
      long drawn;
      try (GoldenRandom.Session session = GoldenRandom.activate(seed)) {
        clientEphemeralPublic = client.getEphemeralPublicFromUs();
        serverEphemeralPublic = server.getEphemeralPublicFromUs();
        // asking again must not generate another key
        assertThat(client.getEphemeralPublicFromUs()).isEqualTo(clientEphemeralPublic);
        drawn = session.bytesDrawn();
      }

      client.setEphemeralPublicFromThem(serverEphemeralPublic);
      server.setEphemeralPublicFromThem(clientEphemeralPublic);
      client.calculateSharedSecret(clientContext);
      server.calculateSharedSecret(serverContext);
      client.activateEncryption();
      server.activateEncryption();
      return new Connection(client, server, clientEphemeralPublic, serverEphemeralPublic, drawn);
    }
  }

  private static byte[] encrypt(PeerInHandshake side, byte[] plaintext) {
    ByteBuffer out = ByteBuffer.allocate(plaintext.length + 4096);
    ByteBuffer in = ByteBuffer.wrap(plaintext);
    side.getPeerChiperStreams().encrypt(in, out);
    assertThat(in.hasRemaining()).isFalse();
    return Arrays.copyOf(out.array(), out.position());
  }

  private static byte[] decrypt(PeerInHandshake side, byte[] wire) throws PeerProtocolException {
    ByteBuffer out = ByteBuffer.allocate(wire.length);
    side.getPeerChiperStreams().decrypt(ByteBuffer.wrap(wire), out);
    return Arrays.copyOf(out.array(), out.position());
  }

  /** {@code [4 length][12 nonce = counter][ciphertext + tag]} with the given key, no AAD. */
  private static byte[] referenceFrame(byte[] key, long counter, byte[] plaintext) {
    byte[] nonce = ByteBuffer.allocate(12).putInt(0).putLong(counter).array();
    byte[] ciphertext = Reference.gcmEncrypt(key, nonce, plaintext, null);
    return ByteBuffer.allocate(4 + 12 + ciphertext.length)
        .putInt(12 + ciphertext.length)
        .put(nonce)
        .put(ciphertext)
        .array();
  }

  private static void pinHandshake(String prefix, String seed, String clientName, String serverName)
      throws Exception {
    pinHandshake(GOLDEN, prefix, seed, clientName, serverName);
  }

  private static void pinHandshake(
      GoldenFile golden, String prefix, String seed, String clientName, String serverName)
      throws Exception {
    Connection connection = connect(seed, clientName, serverName);

    // --- ephemeral keys: 32 random bytes each, client first ---
    byte[] clientEphemeralPrivate = GoldenRandom.streamBytes(seed, 0, 32);
    byte[] serverEphemeralPrivate = GoldenRandom.streamBytes(seed, 32, 32);
    assertThat(connection.randomBytesDrawn()).isEqualTo(64);
    assertThat(connection.clientEphemeralPublic())
        .isEqualTo(Reference.x25519Public(clientEphemeralPrivate));
    assertThat(connection.serverEphemeralPublic())
        .isEqualTo(Reference.x25519Public(serverEphemeralPrivate));
    golden.bytes(prefix + ".client.ephemeral-public", connection.clientEphemeralPublic());
    golden.bytes(prefix + ".server.ephemeral-public", connection.serverEphemeralPublic());

    // --- key schedule, derived independently ---
    byte[] shared = Reference.x25519(clientEphemeralPrivate, connection.serverEphemeralPublic());
    assertThat(shared)
        .isEqualTo(Reference.x25519(serverEphemeralPrivate, connection.clientEphemeralPublic()));
    byte[] clientVerifyKey = Fixtures.verifyKey(clientName);
    byte[] serverVerifyKey = Fixtures.verifyKey(serverName);
    boolean clientIsSmaller = Arrays.compareUnsigned(clientVerifyKey, serverVerifyKey) <= 0;
    byte[] smaller = clientIsSmaller ? clientVerifyKey : serverVerifyKey;
    byte[] larger = clientIsSmaller ? serverVerifyKey : clientVerifyKey;
    byte[] clientToServerKey =
        Reference.hkdfSha256(shared, smaller, Fixtures.ascii("tcp-client"), 32);
    byte[] serverToClientKey =
        Reference.hkdfSha256(shared, larger, Fixtures.ascii("tcp-server"), 32);
    // NB: "*.client-verify-key-is-the-smaller-one" and "*.key.*" pin values this test computes
    // itself (Arrays.compareUnsigned, Reference.hkdfSha256), not bytes the node produced; the node
    // is held to them by the frames below, which must equal the reference frames under exactly
    // these keys
    golden.text(
        prefix + ".client-verify-key-is-the-smaller-one", Boolean.toString(clientIsSmaller));
    golden.bytes(prefix + ".key.client-to-server", clientToServerKey);
    golden.bytes(prefix + ".key.server-to-client", serverToClientKey);

    // --- first frames of both directions ---
    byte[] c0 = encrypt(connection.client(), FIRST_FROM_CLIENT);
    byte[] c1 = encrypt(connection.client(), SECOND_FROM_CLIENT);
    byte[] s0 = encrypt(connection.server(), FIRST_FROM_SERVER);
    byte[] s1 = encrypt(connection.server(), SECOND_FROM_SERVER);
    golden.bytes(prefix + ".frame.client-to-server.0", c0);
    golden.bytes(prefix + ".frame.client-to-server.1", c1);
    golden.bytes(prefix + ".frame.server-to-client.0", s0);
    golden.bytes(prefix + ".frame.server-to-client.1", s1);

    // the node's frames are exactly what the independently derived keys produce
    assertThat(c0).isEqualTo(referenceFrame(clientToServerKey, 0, FIRST_FROM_CLIENT));
    assertThat(c1).isEqualTo(referenceFrame(clientToServerKey, 1, SECOND_FROM_CLIENT));
    assertThat(s0).isEqualTo(referenceFrame(serverToClientKey, 0, FIRST_FROM_SERVER));
    assertThat(s1).isEqualTo(referenceFrame(serverToClientKey, 1, SECOND_FROM_SERVER));

    // ... and the other side decrypts them
    assertThat(decrypt(connection.server(), Reference.concat(c0, c1)))
        .isEqualTo(Reference.concat(FIRST_FROM_CLIENT, SECOND_FROM_CLIENT));
    assertThat(decrypt(connection.client(), s0)).isEqualTo(FIRST_FROM_SERVER);
    assertThat(decrypt(connection.client(), s1)).isEqualTo(SECOND_FROM_SERVER);
  }

  @Test
  @Order(1)
  void aliceDialsBob() throws Exception {
    pinHandshake("alice-dials-bob", "handshake/alice-dials-bob", "alice", "bob");
  }

  /** The same pair with swapped roles: the salt/role assignment of the key schedule flips. */
  @Test
  @Order(2)
  void bobDialsAlice() throws Exception {
    pinHandshake("bob-dials-alice", "handshake/bob-dials-alice", "bob", "alice");
  }

  /**
   * Receive direction against checked-in bytes: a node that runs the same key exchange decrypts the
   * checked-in frames of its peer, whoever produced them.
   */
  @Test
  @Order(3)
  void checkedInFramesDecryptOnAFreshConnectionWithTheSameKeys() throws Exception {
    Connection connection = connect("handshake/alice-dials-bob", "alice", "bob");

    byte[] fromClient =
        Reference.concat(
            GOLDEN.input("alice-dials-bob.frame.client-to-server.0"),
            GOLDEN.input("alice-dials-bob.frame.client-to-server.1"));
    byte[] fromServer =
        Reference.concat(
            GOLDEN.input("alice-dials-bob.frame.server-to-client.0"),
            GOLDEN.input("alice-dials-bob.frame.server-to-client.1"));

    assertThat(decrypt(connection.server(), fromClient))
        .isEqualTo(Reference.concat(FIRST_FROM_CLIENT, SECOND_FROM_CLIENT));
    assertThat(decrypt(connection.client(), fromServer))
        .isEqualTo(Reference.concat(FIRST_FROM_SERVER, SECOND_FROM_SERVER));
  }

  @Test
  @Order(4)
  void tamperedReplayedAndMisdirectedFramesAreRejected() throws Exception {
    byte[] frame0 = GOLDEN.input("alice-dials-bob.frame.client-to-server.0");
    byte[] frame1 = GOLDEN.input("alice-dials-bob.frame.client-to-server.1");

    for (int position : new int[] {4 + 12, frame0.length - 1}) {
      Connection connection = connect("handshake/alice-dials-bob", "alice", "bob");
      byte[] tampered = frame0.clone();
      tampered[position] ^= 0x01;
      assertThatThrownBy(() -> decrypt(connection.server(), tampered))
          .as("bit flip at %s", position)
          .isInstanceOf(PeerProtocolException.class);
    }

    // out of order: frame 1 where frame 0 is expected
    Connection reordered = connect("handshake/alice-dials-bob", "alice", "bob");
    assertThatThrownBy(() -> decrypt(reordered.server(), frame1))
        .isInstanceOf(PeerProtocolException.class);

    // replay: frame 0 twice
    Connection replayed = connect("handshake/alice-dials-bob", "alice", "bob");
    assertThat(decrypt(replayed.server(), frame0)).isEqualTo(FIRST_FROM_CLIENT);
    assertThatThrownBy(() -> decrypt(replayed.server(), frame0))
        .isInstanceOf(PeerProtocolException.class);

    // wrong direction: the client cannot decrypt its own frame (per-direction keys)
    Connection reflected = connect("handshake/alice-dials-bob", "alice", "bob");
    assertThatThrownBy(() -> decrypt(reflected.client(), frame0))
        .isInstanceOf(PeerProtocolException.class);

    // other session: the same identities with other ephemeral keys
    Connection otherSession = connect("handshake/another-session", "alice", "bob");
    assertThatThrownBy(() -> decrypt(otherSession.server(), frame0))
        .isInstanceOf(PeerProtocolException.class);
  }

  /**
   * A write larger than one frame is split at 32 KiB; pinned as a digest to keep the file small.
   */
  @Test
  @Order(5)
  void aLargeWriteIsSplitIntoFramesOf32KiB() throws Exception {
    Connection connection = connect("handshake/alice-dials-bob", "alice", "bob");
    byte[] plaintext = Fixtures.counting(7, 40_000);

    byte[] wire = encrypt(connection.client(), plaintext);

    assertThat(wire).hasSize(40_000 + 2 * (4 + 12 + 16));
    assertThat(ByteBuffer.wrap(wire).getInt()).isEqualTo(12 + 32 * 1024 + 16);
    GOLDEN.bytes("alice-dials-bob.large-write.sha256", Reference.sha256(wire));
    assertThat(decrypt(connection.server(), wire)).isEqualTo(plaintext);
  }

  /**
   * A peer that sends a degenerate ephemeral X25519 key (see {@link
   * Fixtures#degenerateX25519Keys()}) could dictate the session keys. The key schedule must refuse
   * it with exactly the checked {@link PeerProtocolException} — the reader thread turns that into a
   * quiet disconnect, anything unchecked would unwind it — and must leave the handshake without
   * session keys. Both roles.
   */
  @Test
  @Order(6)
  void aDegenerateEphemeralKeyOfThePeerIsRejectedAsAProtocolViolation() throws Exception {
    ServerContext alice = Fixtures.context("alice");
    for (Map.Entry<String, byte[]> key : Fixtures.degenerateX25519Keys().entrySet()) {
      for (boolean weDialled : new boolean[] {true, false}) {
        String label = key.getKey() + (weDialled ? ", we dialled" : ", we accepted");
        try (SocketChannel channel = SocketChannel.open()) {
          PeerInHandshake handshake =
              weDialled
                  ? new PeerInHandshake(
                      "127.0.0.1",
                      new Peer("127.0.0.1", 59558, Fixtures.publicIdentity("bob")),
                      channel)
                  : new PeerInHandshake("127.0.0.1", channel);
          handshake.setNodeId(Fixtures.publicIdentity("bob"));
          try (GoldenRandom.Session session = GoldenRandom.activate("handshake/degenerate")) {
            handshake.getEphemeralPublicFromUs();
          }
          handshake.setEphemeralPublicFromThem(key.getValue());

          assertThatThrownBy(() -> handshake.calculateSharedSecret(alice))
              .as(label)
              .isExactlyInstanceOf(PeerProtocolException.class);
          // no session keys were derived: the cipher streams cannot be switched on
          assertThatThrownBy(handshake::activateEncryption)
              .as(label)
              .isInstanceOf(IllegalStateException.class);
          assertThat(handshake.getPeerChiperStreams()).as(label).isNull();
        }
      }
    }

    // control: the same sequence with an honest key derives keys
    try (SocketChannel channel = SocketChannel.open()) {
      PeerInHandshake handshake = new PeerInHandshake("127.0.0.1", channel);
      handshake.setNodeId(Fixtures.publicIdentity("bob"));
      try (GoldenRandom.Session session = GoldenRandom.activate("handshake/degenerate")) {
        handshake.getEphemeralPublicFromUs();
      }
      handshake.setEphemeralPublicFromThem(Fixtures.x25519Public("bob"));
      handshake.calculateSharedSecret(alice);
      handshake.activateEncryption();
      assertThat(handshake.getPeerChiperStreams()).isNotNull();
    }
  }

  /**
   * Length floor and ceiling of a received frame: the payload length (nonce + ciphertext + tag)
   * must be within {@code [12 + 16, 12 + 32 KiB + 16]}. A length outside is refused with {@link
   * PeerProtocolException} as soon as the 4-byte length field has arrived — before a single payload
   * byte is buffered — and equally when the whole bogus frame arrives at once.
   */
  @Test
  @Order(7)
  void framesBelowTheMinimumOrAboveTheMaximumLengthAreRejected() throws Exception {
    int minimum = 12 + 16;
    int maximum = 12 + 32 * 1024 + 16;
    int[] invalid = {
      minimum - 1, 16, 12, 11, 1, 0, -1, Integer.MIN_VALUE, maximum + 1, Integer.MAX_VALUE
    };
    for (int length : invalid) {
      // the length field alone
      Connection lengthOnly = connect("handshake/alice-dials-bob", "alice", "bob");
      byte[] header = ByteBuffer.allocate(4).putInt(length).array();
      assertThatThrownBy(() -> decrypt(lengthOnly.server(), header))
          .as("length field %s alone", length)
          .isExactlyInstanceOf(PeerProtocolException.class);

      // the length field followed by as many bytes as it announces (nonce = expected counter 0)
      if (length >= 0 && length <= maximum + 1) {
        Connection complete = connect("handshake/alice-dials-bob", "alice", "bob");
        byte[] frame = ByteBuffer.allocate(4 + length).putInt(length).array();
        assertThatThrownBy(() -> decrypt(complete.server(), frame))
            .as("complete frame with length %s", length)
            .isExactlyInstanceOf(PeerProtocolException.class);
      }
    }

    // control, the floor itself: a frame around the empty plaintext is the shortest valid frame
    byte[] clientToServerKey = GOLDEN.input("alice-dials-bob.key.client-to-server");
    byte[] empty = referenceFrame(clientToServerKey, 0, new byte[0]);
    assertThat(ByteBuffer.wrap(empty).getInt()).isEqualTo(minimum);
    Connection floor = connect("handshake/alice-dials-bob", "alice", "bob");
    assertThat(decrypt(floor.server(), empty)).isEmpty();
    // ... and it counts as frame 0: the next one must carry counter 1
    byte[] next = referenceFrame(clientToServerKey, 1, FIRST_FROM_CLIENT);
    assertThat(decrypt(floor.server(), next)).isEqualTo(FIRST_FROM_CLIENT);

    // control, the ceiling itself: a full 32 KiB frame is accepted
    byte[] full = Fixtures.counting(3, 32 * 1024);
    byte[] largest = referenceFrame(clientToServerKey, 0, full);
    assertThat(ByteBuffer.wrap(largest).getInt()).isEqualTo(maximum);
    Connection ceiling = connect("handshake/alice-dials-bob", "alice", "bob");
    assertThat(decrypt(ceiling.server(), largest)).isEqualTo(full);
  }

  // ---------------------------------------------------------------------------------------------
  // J0-1: which verify key is the salt of which direction
  // ---------------------------------------------------------------------------------------------

  /**
   * The pair alice/bob cannot tell how the two verify keys are ordered for the HKDF salt: their
   * verify keys start with {@code 0x38}/{@code 0x40} and their KademliaIds with {@code 4b}/{@code
   * e6}, so a signed byte comparison, a comparison of the KademliaIds or of the 64-byte public
   * exports all yield the same order. rupert and sybil can:
   *
   * <ul>
   *   <li>verify keys {@code 0e86...} and {@code bea0...} lie on both sides of {@code 0x80}, so the
   *       unsigned comparison (production: {@code Arrays.compareUnsigned(...) <= 0}, rupert first)
   *       and the signed one (sybil first) disagree;
   *   <li>KademliaIds {@code 5217...} and {@code 3ddc...} are ordered the other way round than the
   *       verify keys (sybil first, signed and unsigned alike);
   *   <li>the 64-byte public export starts with the verify key, so its order is <b>always</b> the
   *       verify-key order (unsigned: rupert first, signed: sybil first). Comparing the exports
   *       unsigned instead of the verify keys is therefore an equivalent change that no fixture can
   *       detect; comparing them signed is caught like the signed verify-key comparison.
   * </ul>
   *
   * <p>Found by enumerating the fixture names {@code alice, bob, carol, dave, erin, frank, grace,
   * heidi, ivan, judy, mallory, niaj, olivia, peggy, rupert, sybil, trent, victor, walter, oscar}
   * through {@link Fixtures#verifyKey}/{@link Fixtures#kademliaId} and keeping the pairs whose
   * verify keys straddle {@code 0x80} and whose KademliaId order (signed and unsigned) is the
   * reverse of the unsigned verify-key order; rupert/sybil is the first such pair of two otherwise
   * unused names. The search is not part of the tests: {@link
   * #keyOrderFixtureStraddlesTheSignBit()} pins the properties it selected for.
   */
  @Test
  @Order(8)
  void keyOrderFixtureStraddlesTheSignBit() {
    byte[] rupert = Fixtures.verifyKey("rupert");
    byte[] sybil = Fixtures.verifyKey("sybil");
    assertThat(Arrays.compareUnsigned(rupert, sybil)).as("unsigned verify keys").isNegative();
    assertThat(Arrays.compare(rupert, sybil)).as("signed verify keys").isPositive();
    byte[] rupertId = Fixtures.kademliaId("rupert");
    byte[] sybilId = Fixtures.kademliaId("sybil");
    assertThat(Arrays.compareUnsigned(rupertId, sybilId)).as("unsigned KademliaIds").isPositive();
    assertThat(Arrays.compare(rupertId, sybilId)).as("signed KademliaIds").isPositive();
    // the public identities production sees carry exactly these bytes
    assertThat(Fixtures.publicIdentity("rupert").getKademliaId().getBytes()).isEqualTo(rupertId);
    assertThat(Fixtures.publicIdentity("sybil").getKademliaId().getBytes()).isEqualTo(sybilId);
  }

  /** rupert (the smaller verify key, unsigned) dials: its key is the salt of "tcp-client". */
  @Test
  @Order(9)
  void rupertDialsSybil() throws Exception {
    pinHandshake(
        GOLDEN_KEY_ORDER, "rupert-dials-sybil", "handshake/rupert-dials-sybil", "rupert", "sybil");
  }

  /** sybil (the larger verify key, unsigned) dials: the client's key is the "tcp-server" salt. */
  @Test
  @Order(10)
  void sybilDialsRupert() throws Exception {
    pinHandshake(
        GOLDEN_KEY_ORDER, "sybil-dials-rupert", "handshake/sybil-dials-rupert", "sybil", "rupert");
  }

  // ---------------------------------------------------------------------------------------------
  // J0-8: reassembly of frames that arrive in pieces, and the empty write
  // ---------------------------------------------------------------------------------------------

  /** Feeds {@code wire} in pieces of the given sizes (the rest last) and collects the plaintext. */
  private static byte[] decryptInPieces(PeerInHandshake side, byte[] wire, int... pieceSizes)
      throws PeerProtocolException {
    ByteBuffer out = ByteBuffer.allocate(wire.length);
    int offset = 0;
    for (int size : pieceSizes) {
      side.getPeerChiperStreams().decrypt(ByteBuffer.wrap(wire, offset, size), out);
      offset += size;
    }
    side.getPeerChiperStreams().decrypt(ByteBuffer.wrap(wire, offset, wire.length - offset), out);
    return Arrays.copyOf(out.array(), out.position());
  }

  /**
   * TCP delivers a frame in whatever pieces it likes: the receiver buffers the partial frame and
   * yields nothing until it is complete — a frame in pieces of 4, 10 and the rest, and two frames
   * cut inside the length field, inside the nonce and inside the tag of the first one.
   */
  @Test
  @Order(11)
  void aFrameDeliveredInPiecesIsReassembled() throws Exception {
    byte[] frame0 = GOLDEN.input("alice-dials-bob.frame.client-to-server.0");
    byte[] frame1 = GOLDEN.input("alice-dials-bob.frame.client-to-server.1");

    Connection pieces = connect("handshake/alice-dials-bob", "alice", "bob");
    ByteBuffer out = ByteBuffer.allocate(frame0.length);
    pieces.server().getPeerChiperStreams().decrypt(ByteBuffer.wrap(frame0, 0, 4), out);
    assertThat(out.position()).as("after the length field").isZero();
    assertThat(pieces.server().getPeerChiperStreams().pendingDecryptBytes()).isEqualTo(4);
    pieces.server().getPeerChiperStreams().decrypt(ByteBuffer.wrap(frame0, 4, 10), out);
    assertThat(out.position()).as("after 14 bytes").isZero();
    assertThat(pieces.server().getPeerChiperStreams().pendingDecryptBytes()).isEqualTo(14);
    pieces
        .server()
        .getPeerChiperStreams()
        .decrypt(ByteBuffer.wrap(frame0, 14, frame0.length - 14), out);
    assertThat(Arrays.copyOf(out.array(), out.position())).isEqualTo(FIRST_FROM_CLIENT);
    assertThat(pieces.server().getPeerChiperStreams().pendingDecryptBytes()).isZero();

    byte[] both = Reference.concat(frame0, frame1);
    byte[] expected = Reference.concat(FIRST_FROM_CLIENT, SECOND_FROM_CLIENT);
    // a cut inside frame 1's length field, inside its nonce, one byte before its end, and one
    // inside frame 0's tag
    for (int cut :
        new int[] {frame0.length + 2, frame0.length + 4 + 6, both.length - 1, frame0.length - 3}) {
      Connection connection = connect("handshake/alice-dials-bob", "alice", "bob");
      assertThat(decryptInPieces(connection.server(), both, cut))
          .as("cut at %s", cut)
          .isEqualTo(expected);
    }
    // byte by byte
    Connection byteByByte = connect("handshake/alice-dials-bob", "alice", "bob");
    int[] ones = new int[both.length - 1];
    Arrays.fill(ones, 1);
    assertThat(decryptInPieces(byteByByte.server(), both, ones)).isEqualTo(expected);
  }

  /**
   * Encrypting nothing writes nothing and uses no nonce: the next write is still frame 0. Pinned as
   * today's behaviour (there is no empty frame on the wire unless a peer sends one, see the length
   * floor above).
   */
  @Test
  @Order(12)
  void encryptingNothingWritesNoFrameAndUsesNoNonce() throws Exception {
    Connection connection = connect("handshake/alice-dials-bob", "alice", "bob");

    assertThat(encrypt(connection.client(), new byte[0])).isEmpty();

    assertThat(encrypt(connection.client(), FIRST_FROM_CLIENT))
        .isEqualTo(GOLDEN.input("alice-dials-bob.frame.client-to-server.0"));
  }
}
