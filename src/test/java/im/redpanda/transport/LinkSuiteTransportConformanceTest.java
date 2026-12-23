package im.redpanda.transport;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import im.redpanda.core.ServerContext;
import im.redpanda.crypto.Aead;
import im.redpanda.crypto.DiffieHellman;
import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.suite.LinkSuite;
import im.redpanda.crypto.suite.TestSuites;
import im.redpanda.identity.NodeId;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.stream.Stream;
import org.assertj.core.api.AbstractThrowableAssert;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;

/**
 * Protocol-level conformance of the transport context (SPEC-crypto-agility §8.2): the real key
 * schedule ({@link LinkKeySchedule}), the real frame codec ({@link GcmFramedStreams}) and the
 * handshake state object ({@link PeerInHandshake}) run over <b>every Diffie-Hellman</b> LINK row of
 * {@link TestSuites#registry()} — the shipped L-P23 and the test-only suite {@code 0xFF01}, whose
 * key, nonce, tag and public key lengths all differ from those of protocol 23. Nothing here names a
 * length: every expectation is computed from the suite, so a 32/12/16 left in the production code
 * fails on the fake row.
 *
 * <p>The protocol-23 handshake exchanges Diffie-Hellman public keys, so it is defined for DH rows
 * only. The KEM rows of protocol 24 (L-H1, L-H2) are selected out explicitly ({@link
 * LinkSuite#usesKem()}); their suite-level KEM round trip runs in {@code SuiteConformanceTest}, and
 * their protocol-level checks with the protocol-24 handshake are in {@code HandshakeV24Test}.
 */
class LinkSuiteTransportConformanceTest {

  private static final byte[] MESSAGE =
      "link conformance message, longer than one cipher block".getBytes(StandardCharsets.UTF_8);

  private static List<LinkSuite> allLinkSuites() {
    return TestSuites.registry().suites().stream()
        .filter(LinkSuite.class::isInstance)
        .map(LinkSuite.class::cast)
        .toList();
  }

  /** The LINK rows the protocol-23 handshake is defined for: those over a Diffie-Hellman. */
  private static List<LinkSuite> linkSuites() {
    return allLinkSuites().stream().filter(suite -> !suite.usesKem()).toList();
  }

  /** Guards the selection: DH rows are run, KEM rows are left out by name, nothing else. */
  @Test
  void theRunCoversEveryDhLinkRowAndLeavesOutExactlyTheKemRows() {
    assertThat(linkSuites()).extracting(LinkSuite::name).containsExactly("L-P23", "L-FAKE");
    assertThat(allLinkSuites())
        .filteredOn(LinkSuite::usesKem)
        .extracting(LinkSuite::name)
        .containsExactly("L-H1", "L-H2");
  }

  @Test
  void theRegistryUnderTestContainsTheFakeSuiteWithLengthsUnlikeProtocol23() {
    LinkSuite fake = TestSuites.fakeLink();

    assertThat(linkSuites()).hasSizeGreaterThanOrEqualTo(2).contains(fake);
    assertThat(fake.aead().keyLength()).isNotEqualTo(32);
    assertThat(fake.aead().nonceLength()).isNotEqualTo(12);
    assertThat(fake.aead().tagLength()).isNotEqualTo(16);
    assertThat(fake.keyAgreement().publicKeyLength()).isNotEqualTo(32);
    assertThat(fake.keyAgreement().privateKeyLength()).isNotEqualTo(32);
    assertThat(fake.keyAgreement().sharedSecretLength()).isNotEqualTo(32);
  }

  @TestFactory
  Stream<DynamicTest> everyLinkRow() {
    List<DynamicTest> tests = new ArrayList<>();
    for (LinkSuite suite : linkSuites()) {
      String row = "LINK " + suite.id() + " " + suite.name() + ": ";
      tests.add(DynamicTest.dynamicTest(row + "key schedule", () -> keySchedule(suite)));
      tests.add(DynamicTest.dynamicTest(row + "frames both ways", () -> frames(suite)));
      tests.add(DynamicTest.dynamicTest(row + "tampering", () -> tampering(suite)));
      tests.add(DynamicTest.dynamicTest(row + "unusable peer key", () -> unusablePeerKey(suite)));
      tests.add(DynamicTest.dynamicTest(row + "handshake objects", () -> handshakeObjects(suite)));
    }
    return tests.stream();
  }

  /** The two sides of one connection: ephemeral key pairs and identity verify keys. */
  private record Sides(
      KeyPair clientEphemeral, KeyPair serverEphemeral, byte[] clientVerify, byte[] serverVerify) {

    static Sides fresh(LinkSuite suite) {
      DiffieHellman dh = suite.keyAgreement();
      return new Sides(
          dh.generateKeyPair(),
          dh.generateKeyPair(),
          new NodeId().getVerifyKeyBytes(),
          new NodeId().getVerifyKeyBytes());
    }

    LinkKeySchedule.SessionKeys clientKeys(LinkSuite suite) throws PeerProtocolException {
      return LinkKeySchedule.derive(
          suite,
          clientEphemeral.privateKey(),
          serverEphemeral.publicKey().bytes(),
          clientVerify,
          serverVerify,
          true);
    }

    LinkKeySchedule.SessionKeys serverKeys(LinkSuite suite) throws PeerProtocolException {
      return LinkKeySchedule.derive(
          suite,
          serverEphemeral.privateKey(),
          clientEphemeral.publicKey().bytes(),
          serverVerify,
          clientVerify,
          false);
    }
  }

  /** Client stream at index 0, server stream at index 1. */
  private static GcmFramedStreams[] connectedStreams(LinkSuite suite) throws Exception {
    Sides sides = Sides.fresh(suite);
    LinkKeySchedule.SessionKeys client = sides.clientKeys(suite);
    LinkKeySchedule.SessionKeys server = sides.serverKeys(suite);
    return new GcmFramedStreams[] {
      new GcmFramedStreams(suite.aead(), client.sendKey(), client.receiveKey()),
      new GcmFramedStreams(suite.aead(), server.sendKey(), server.receiveKey())
    };
  }

  private static void keySchedule(LinkSuite suite) throws Exception {
    Sides sides = Sides.fresh(suite);
    LinkKeySchedule.SessionKeys client = sides.clientKeys(suite);
    LinkKeySchedule.SessionKeys server = sides.serverKeys(suite);

    assertThat(client.sendKey()).hasSize(suite.aead().keyLength()).isEqualTo(server.receiveKey());
    assertThat(server.sendKey()).hasSize(suite.aead().keyLength()).isEqualTo(client.receiveKey());
    assertThat(client.sendKey()).as("one key per direction").isNotEqualTo(client.receiveKey());

    // The identity keys are part of the schedule: other identities, other keys in both
    // directions (the smaller verify key salts the client key, the larger one the server key).
    Sides otherIdentities =
        new Sides(
            sides.clientEphemeral(),
            sides.serverEphemeral(),
            new NodeId().getVerifyKeyBytes(),
            new NodeId().getVerifyKeyBytes());
    assertThat(otherIdentities.clientKeys(suite).sendKey()).isNotEqualTo(client.sendKey());
    assertThat(otherIdentities.clientKeys(suite).receiveKey()).isNotEqualTo(client.receiveKey());
  }

  private static void frames(LinkSuite suite) throws Exception {
    Aead aead = suite.aead();
    int overhead = Integer.BYTES + aead.nonceLength() + aead.tagLength();
    assertThat(GcmFramedStreams.frameOverhead(aead)).isEqualTo(overhead);
    GcmFramedStreams[] streams = connectedStreams(suite);
    assertThat(streams[0].frameOverhead()).isEqualTo(overhead);

    for (int direction = 0; direction < 2; direction++) {
      GcmFramedStreams sender = streams[direction];
      GcmFramedStreams receiver = streams[1 - direction];
      for (int frame = 0; frame < 3; frame++) {
        ByteBuffer wire = ByteBuffer.allocate(1024);
        sender.encrypt(ByteBuffer.wrap(MESSAGE), wire);
        wire.flip();

        // [4 length][nonce][ciphertext + tag], every length the suite's
        assertThat(wire.remaining()).isEqualTo(MESSAGE.length + overhead);
        assertThat(wire.getInt(0))
            .isEqualTo(aead.nonceLength() + MESSAGE.length + aead.tagLength());
        byte[] nonce = new byte[aead.nonceLength()];
        wire.get(Integer.BYTES, nonce);
        byte[] expectedNonce = new byte[aead.nonceLength()];
        expectedNonce[expectedNonce.length - 1] = (byte) frame;
        assertThat(nonce).as("big-endian frame counter").isEqualTo(expectedNonce);

        ByteBuffer plain = ByteBuffer.allocate(1024);
        receiver.decrypt(wire, plain);
        plain.flip();
        byte[] received = new byte[plain.remaining()];
        plain.get(received);
        assertThat(received).isEqualTo(MESSAGE);
        assertThat(receiver.pendingDecryptBytes()).isZero();
      }
    }

    // A write larger than one frame is split, and each frame carries the suite's overhead.
    byte[] large = new byte[2 * GcmFramedStreams.MAX_PLAINTEXT_PER_FRAME + 17];
    new Random(4).nextBytes(large);
    ByteBuffer wire = ByteBuffer.allocate(large.length + 3 * overhead);
    streams[0].encrypt(ByteBuffer.wrap(large), wire);
    assertThat(wire.position()).isEqualTo(large.length + 3 * overhead);
    assertThat(wire.getInt(0))
        .isEqualTo(
            aead.nonceLength() + GcmFramedStreams.MAX_PLAINTEXT_PER_FRAME + aead.tagLength());
    wire.flip();
    ByteBuffer plain = ByteBuffer.allocate(large.length);
    streams[1].decrypt(wire, plain);
    assertThat(plain.array()).isEqualTo(large);

    // The smallest and largest frame lengths the receiver accepts follow the suite as well.
    assertFrameLengthRejected(suite, aead.nonceLength() + aead.tagLength() - 1);
    assertFrameLengthRejected(
        suite,
        aead.nonceLength() + GcmFramedStreams.MAX_PLAINTEXT_PER_FRAME + aead.tagLength() + 1);
  }

  private static void assertFrameLengthRejected(LinkSuite suite, int length) throws Exception {
    GcmFramedStreams receiver = connectedStreams(suite)[1];
    ByteBuffer bogus = ByteBuffer.allocate(Integer.BYTES).putInt(length).flip();
    assertThatThrownBy(() -> receiver.decrypt(bogus, ByteBuffer.allocate(64)))
        .isInstanceOf(PeerProtocolException.class)
        .hasMessage("invalid GCM frame length: " + length);
  }

  private static void tampering(LinkSuite suite) throws Exception {
    Aead aead = suite.aead();
    int ciphertextStart = Integer.BYTES + aead.nonceLength();
    int[] positions = {
      ciphertextStart, ciphertextStart + MESSAGE.length, ciphertextStart + MESSAGE.length - 1
    };
    for (int position : positions) {
      GcmFramedStreams[] streams = connectedStreams(suite);
      ByteBuffer wire = ByteBuffer.allocate(1024);
      streams[0].encrypt(ByteBuffer.wrap(MESSAGE), wire);
      wire.put(position, (byte) (wire.get(position) ^ 0x01));
      wire.flip();

      ByteBuffer plain = ByteBuffer.allocate(1024);
      assertThatThrownBy(() -> streams[1].decrypt(wire, plain))
          .as("byte %d of the frame modified", position)
          .isInstanceOf(PeerProtocolException.class)
          .hasMessage("GCM frame authentication failed");
      assertThat(plain.position()).as("no plaintext may be produced").isZero();
    }

    // A frame does not open in the direction it was not sent in.
    GcmFramedStreams[] streams = connectedStreams(suite);
    ByteBuffer wire = ByteBuffer.allocate(1024);
    streams[0].encrypt(ByteBuffer.wrap(MESSAGE), wire);
    wire.flip();
    assertThatThrownBy(() -> streams[0].decrypt(wire, ByteBuffer.allocate(1024)))
        .isInstanceOf(PeerProtocolException.class)
        .hasMessage("GCM frame authentication failed");

    // A modified nonce is caught by the counter check before the AEAD runs.
    GcmFramedStreams[] fresh = connectedStreams(suite);
    ByteBuffer replay = ByteBuffer.allocate(1024);
    fresh[0].encrypt(ByteBuffer.wrap(MESSAGE), replay);
    replay.put(ciphertextStart - 1, (byte) 1);
    replay.flip();
    assertThatThrownBy(() -> fresh[1].decrypt(replay, ByteBuffer.allocate(1024)))
        .isInstanceOf(PeerProtocolException.class)
        .hasMessageContaining("unexpected GCM frame nonce");
  }

  /**
   * A peer key the key agreement cannot use — all zero (degenerate for X25519), of the wrong
   * length, or empty — ends in {@link PeerProtocolException}; nothing unchecked escapes. The exact
   * message is pinned for the shipped suites only (the protocol-23 log line must not change); for
   * the fake suite, whose key agreement is not X25519, only the type is the contract.
   */
  private static void unusablePeerKey(LinkSuite suite) {
    DiffieHellman dh = suite.keyAgreement();
    KeyPair ours = dh.generateKeyPair();
    byte[] verifyA = new NodeId().getVerifyKeyBytes();
    byte[] verifyB = new NodeId().getVerifyKeyBytes();
    byte[][] unusable = {
      new byte[dh.publicKeyLength()],
      new byte[dh.publicKeyLength() - 1],
      new byte[dh.publicKeyLength() + 1],
      new byte[0]
    };
    boolean fake = suite.id().equals(TestSuites.FAKE_SUITE_ID);
    for (byte[] theirs : unusable) {
      for (boolean initiatedByUs : new boolean[] {true, false}) {
        AbstractThrowableAssert<?, ?> refusal =
            assertThatThrownBy(
                    () ->
                        LinkKeySchedule.derive(
                            suite, ours.privateKey(), theirs, verifyA, verifyB, initiatedByUs))
                .as("peer key of %d zero bytes", theirs.length)
                .isInstanceOf(PeerProtocolException.class);
        if (!fake) {
          // of the suite's length it is a key, though a useless one; otherwise it is none
          refusal.hasMessageStartingWith(
              (theirs.length == dh.publicKeyLength() ? "degenerate" : "malformed")
                  + " ephemeral X25519 key from peer: ");
        }
      }
    }
  }

  /**
   * The same over the handshake state objects, as {@code ConnectionHandler} drives them: both sides
   * announce an ephemeral key of the suite's length, derive, activate and talk.
   */
  private static void handshakeObjects(LinkSuite suite) throws Exception {
    ServerContext clientContext = ServerContext.buildDefaultServerContext();
    ServerContext serverContext = ServerContext.buildDefaultServerContext();
    PeerInHandshake client =
        new PeerInHandshake("127.0.0.1", new Peer("127.0.0.1", 1234), null, true, suite);
    PeerInHandshake server = new PeerInHandshake("127.0.0.1", null, null, false, suite);
    client.setNodeId(NodeId.importPublic(serverContext.getNodeId().exportPublic()));
    server.setNodeId(NodeId.importPublic(clientContext.getNodeId().exportPublic()));

    byte[] clientHello = client.getEphemeralPublicFromUs();
    byte[] serverHello = server.getEphemeralPublicFromUs();
    assertThat(clientHello)
        .hasSize(suite.keyAgreement().publicKeyLength())
        .hasSize(server.ephemeralPublicKeyLength());
    assertThat(client.getEphemeralPublicFromUs()).as("generated once").isEqualTo(clientHello);

    client.setEphemeralPublicFromThem(serverHello);
    server.setEphemeralPublicFromThem(clientHello);
    client.calculateSharedSecret(clientContext);
    server.calculateSharedSecret(serverContext);
    client.activateEncryption();
    server.activateEncryption();

    PeerChiperStreams[] streams = {client.getPeerChiperStreams(), server.getPeerChiperStreams()};
    int overhead = Integer.BYTES + suite.aead().nonceLength() + suite.aead().tagLength();
    for (int direction = 0; direction < 2; direction++) {
      ByteBuffer wire = ByteBuffer.allocate(1024);
      streams[direction].encrypt(ByteBuffer.wrap(MESSAGE), wire);
      wire.flip();
      assertThat(wire.remaining()).isEqualTo(MESSAGE.length + overhead);
      ByteBuffer plain = ByteBuffer.allocate(1024);
      streams[1 - direction].decrypt(wire, plain);
      assertThat(Arrays.copyOf(plain.array(), plain.position())).isEqualTo(MESSAGE);
    }
  }
}
