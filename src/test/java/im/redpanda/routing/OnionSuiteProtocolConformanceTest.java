package im.redpanda.routing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import im.redpanda.core.ServerContext;
import im.redpanda.crypto.AeadAuthenticationException;
import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.Layer;
import im.redpanda.crypto.SuiteId;
import im.redpanda.crypto.suite.OnionSuite;
import im.redpanda.crypto.suite.Protocol23Suites;
import im.redpanda.crypto.suite.TestSuites;
import im.redpanda.identity.KademliaId;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.DynamicContainer;
import org.junit.jupiter.api.DynamicNode;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;

/**
 * SPEC-crypto-agility §8.2, protocol level: the real onion codecs — the {@link FlaschenpostV2}
 * layer codec (multi-hop build and peel), the suite-tagged {@link OnionPacketV24} and the {@link
 * GarlicMessage} layer crypto and wire format — run over <b>every</b> ONION row of the registry,
 * including the fake suite {@code 0xFF01} whose public key, nonce, tag and AEAD key lengths and
 * whose cell size all differ from protocol 23. A codec that hard-coded 32/12/16/32/2048 anywhere
 * fails on that row.
 *
 * <p>Not covered, because it is bound to the node identity and not to the suite: {@code
 * GarlicRouter.handle} and {@code GarlicMessage.parseContent()} take the private key from the
 * node's {@code NodeId} (an X25519 identity until MS-CA phase 2), and {@code ReverseGarlic} takes
 * its hop keys from {@code mailbox.ReturnPath}, whose hop descriptor is fixed at 20 + 32 bytes.
 * Their protocol-23 behaviour is pinned by the golden tests and the router tests.
 */
class OnionSuiteProtocolConformanceTest {

  private static final int PREFIX_LEN = 1 + 4 + KademliaId.ID_LENGTH_BYTES;
  private static final byte[] PAYLOAD = "conformance payload".getBytes(StandardCharsets.UTF_8);

  private static final ServerContext CONTEXT = ServerContext.buildDefaultServerContext();

  /** One relay: its id and its static key pair of the suite's key agreement. */
  private record Hop(KademliaId id, KeyPair keys) {
    static Hop generate(OnionSuite suite) {
      return new Hop(new KademliaId(), suite.keyAgreement().generateKeyPair());
    }
  }

  private static List<OnionSuite> onionRows() {
    List<OnionSuite> rows = new ArrayList<>();
    for (SuiteId id : TestSuites.registry().shipped(Layer.ONION)) {
      rows.add(TestSuites.registry().onion(id).orElseThrow());
    }
    return rows;
  }

  @TestFactory
  Stream<DynamicNode> everyOnionRowOfTheRegistryIncludingTheFakeSuite() {
    return onionRows().stream()
        .map(
            suite ->
                DynamicContainer.dynamicContainer(
                    "ONION " + suite.id() + " " + suite.name(),
                    Stream.of(
                        DynamicTest.dynamicTest(
                            "flaschenpost: layout follows the suite", () -> layerLayout(suite)),
                        DynamicTest.dynamicTest(
                            "flaschenpost: three hops build and peel", () -> multiHop(suite)),
                        DynamicTest.dynamicTest(
                            "flaschenpost: tampering fails", () -> layerTamper(suite)),
                        DynamicTest.dynamicTest(
                            "flaschenpost: size bounds", () -> packetBounds(suite)),
                        DynamicTest.dynamicTest(
                            "onion v24: the packet names its suite", () -> onionV24(suite)),
                        DynamicTest.dynamicTest(
                            "garlic: wire format follows the suite", () -> garlicWire(suite)),
                        DynamicTest.dynamicTest(
                            "garlic: nested layers round trip", () -> garlicNested(suite)),
                        DynamicTest.dynamicTest(
                            "garlic: tampering fails", () -> garlicTamper(suite)))));
  }

  /** Guards the factory above against silently running over fewer rows than the registry has. */
  @Test
  void theRunCoversTheStandardRowsAndTheFakeSuite() {
    assertThat(onionRows())
        .extracting(OnionSuite::id)
        .containsExactlyElementsOf(
            Stream.concat(
                    TestSuites.standardRegistry().shipped(Layer.ONION).stream(),
                    Stream.of(TestSuites.FAKE_SUITE_ID))
                .toList())
        .contains(Protocol23Suites.onion().id());
    assertThat(onionRows())
        .as("O-C2 (protocol 24, unused) runs the protocol-23 onion codecs too")
        .extracting(OnionSuite::name)
        .containsExactly("O-C1", "O-C2", "O-FAKE");

    OnionSuite standard = Protocol23Suites.onion();
    OnionSuite fake = TestSuites.registry().onion(TestSuites.FAKE_SUITE_ID).orElseThrow();
    assertThat(fake.cellSize()).isNotEqualTo(standard.cellSize());
    assertThat(fake.aead().nonceLength()).isNotEqualTo(standard.aead().nonceLength());
    assertThat(fake.aead().tagLength()).isNotEqualTo(standard.aead().tagLength());
    assertThat(fake.aead().keyLength()).isNotEqualTo(standard.aead().keyLength());
    assertThat(fake.keyAgreement().publicKeyLength())
        .isNotEqualTo(standard.keyAgreement().publicKeyLength());
    assertThat(FlaschenpostV2.headerLength(fake))
        .isNotEqualTo(FlaschenpostV2.headerLength(standard));
  }

  // ---------------------------------------------------------------- flaschenpost v2

  private static void layerLayout(OnionSuite suite) throws Exception {
    int nonceLength = suite.aead().nonceLength();
    int publicKeyLength = suite.keyAgreement().publicKeyLength();
    int tagLength = suite.aead().tagLength();
    Hop hop = Hop.generate(suite);

    assertThat(FlaschenpostV2.bodyHeaderLength(suite)).isEqualTo(nonceLength + publicKeyLength + 4);
    assertThat(FlaschenpostV2.headerLength(suite))
        .isEqualTo(PREFIX_LEN + nonceLength + publicKeyLength + 4);
    assertThat(FlaschenpostV2.maxCiphertextLength(suite))
        .isEqualTo(suite.cellSize() - FlaschenpostV2.headerLength(suite));
    assertThat(FlaschenpostV2.minCiphertextLength(suite)).isEqualTo(tagLength + 1);

    byte[] body = FlaschenpostV2.encryptLayer(suite, hop.keys().publicKey(), hop.id(), PAYLOAD);
    assertThat(body).hasSize(nonceLength + publicKeyLength + 4 + PAYLOAD.length + tagLength);
    assertThat(ByteBuffer.wrap(body).getInt(nonceLength + publicKeyLength))
        .isEqualTo(PAYLOAD.length + tagLength);
    // the ephemeral key on the wire is a public key of the suite's key agreement
    byte[] ephemeral = Arrays.copyOfRange(body, nonceLength, nonceLength + publicKeyLength);
    assertThat(suite.keyAgreement().publicKey(ephemeral).length()).isEqualTo(publicKeyLength);

    byte[] packet = FlaschenpostV2.buildPacket(suite, 0x01020304, hop.id(), body);
    assertThat(packet).hasSize(suite.cellSize());
    assertThat(packet[0]).isEqualTo(FlaschenpostV2.VERSION);
    assertThat(ByteBuffer.wrap(packet).getInt(1)).isEqualTo(0x01020304);
    assertThat(Arrays.copyOfRange(packet, 5, PREFIX_LEN)).isEqualTo(hop.id().getBytes());
    assertThat(Arrays.copyOfRange(packet, PREFIX_LEN, PREFIX_LEN + body.length)).isEqualTo(body);

    FlaschenpostV2 parsed = FlaschenpostV2.parse(suite, packet);
    assertThat(parsed).isNotNull();
    assertThat(parsed.getPacketId()).isEqualTo(0x01020304);
    assertThat(parsed.getNextHop()).isEqualTo(hop.id());
    assertThat(parsed.decryptLayer(hop.keys().privateKey())).isEqualTo(PAYLOAD);

    // two layers for the same hop share neither nonce nor ephemeral key
    byte[] second = FlaschenpostV2.encryptLayer(suite, hop.keys().publicKey(), hop.id(), PAYLOAD);
    assertThat(Arrays.copyOf(second, nonceLength + publicKeyLength))
        .isNotEqualTo(Arrays.copyOf(body, nonceLength + publicKeyLength));
  }

  private static void multiHop(OnionSuite suite) throws Exception {
    Hop[] hops = {Hop.generate(suite), Hop.generate(suite), Hop.generate(suite)};
    byte[] deliver = deliverPlaintext(PAYLOAD);

    // build, exactly like ReverseGarlic.buildOnion: innermost layer first
    byte[] body =
        FlaschenpostV2.encryptLayer(suite, hops[2].keys().publicKey(), hops[2].id(), deliver);
    for (int i = hops.length - 2; i >= 0; i--) {
      ByteBuffer forward = ByteBuffer.allocate(1 + KademliaId.ID_LENGTH_BYTES + body.length);
      forward.put(FlaschenpostV2.CMD_FORWARD);
      forward.put(hops[i + 1].id().getBytes());
      forward.put(body);
      body =
          FlaschenpostV2.encryptLayer(
              suite, hops[i].keys().publicKey(), hops[i].id(), forward.array());
    }
    int layerCost =
        1 + KademliaId.ID_LENGTH_BYTES + FlaschenpostV2.bodyHeaderLength(suite) + tag(suite);
    assertThat(body)
        .hasSize(
            FlaschenpostV2.bodyHeaderLength(suite) + deliver.length + tag(suite) + 2 * layerCost);
    byte[] packet = FlaschenpostV2.buildPacket(suite, 1, hops[0].id(), body);

    // peel, exactly like GarlicRouter.handle / handleForward
    for (int i = 0; i < hops.length; i++) {
      assertThat(packet).hasSize(suite.cellSize());
      FlaschenpostV2 parsed = FlaschenpostV2.parse(suite, packet);
      assertThat(parsed).isNotNull();
      assertThat(parsed.getNextHop()).isEqualTo(hops[i].id());
      byte[] plaintext = parsed.decryptLayer(hops[i].keys().privateKey());

      if (i == hops.length - 1) {
        assertThat(plaintext).isEqualTo(deliver);
        break;
      }
      assertThat(plaintext[0]).isEqualTo(FlaschenpostV2.CMD_FORWARD);
      KademliaId innerNextHop =
          KademliaId.fromBuffer(ByteBuffer.wrap(plaintext, 1, KademliaId.ID_LENGTH_BYTES));
      assertThat(innerNextHop).isEqualTo(hops[i + 1].id());
      byte[] inner =
          Arrays.copyOfRange(plaintext, 1 + KademliaId.ID_LENGTH_BYTES, plaintext.length);
      packet = FlaschenpostV2.buildPacket(suite, 2 + i, innerNextHop, inner);
    }
  }

  private static void layerTamper(OnionSuite suite) throws Exception {
    Hop hop = Hop.generate(suite);
    Hop other = Hop.generate(suite);
    byte[] body = FlaschenpostV2.encryptLayer(suite, hop.keys().publicKey(), hop.id(), PAYLOAD);
    byte[] packet = FlaschenpostV2.buildPacket(suite, 1, hop.id(), body);
    int ciphertextOffset = FlaschenpostV2.headerLength(suite);
    int ciphertextLength = PAYLOAD.length + tag(suite);

    // every byte of ciphertext and tag is authenticated
    for (int i = 0; i < ciphertextLength; i++) {
      byte[] tampered = packet.clone();
      tampered[ciphertextOffset + i] ^= 0x01;
      assertAuthenticationFails(FlaschenpostV2.parse(suite, tampered), hop);
    }
    // ... and so is the nonce
    byte[] badNonce = packet.clone();
    badNonce[PREFIX_LEN] ^= 0x01;
    assertAuthenticationFails(FlaschenpostV2.parse(suite, badNonce), hop);

    // the next_hop is the AAD: redirecting the packet to another relay breaks authentication
    assertAuthenticationFails(
        FlaschenpostV2.parse(suite, FlaschenpostV2.buildPacket(suite, 1, other.id(), body)), hop);

    // not our layer
    FlaschenpostV2 parsed = FlaschenpostV2.parse(suite, packet);
    assertThatThrownBy(() -> parsed.decryptLayer(other.keys().privateKey()))
        .isInstanceOf(AeadAuthenticationException.class);

    // a changed ephemeral key never yields the plaintext (bad tag, or a key the agreement rejects)
    byte[] badKey = packet.clone();
    badKey[PREFIX_LEN + suite.aead().nonceLength() + 1] ^= 0x01;
    FlaschenpostV2 withBadKey = FlaschenpostV2.parse(suite, badKey);
    assertThatThrownBy(() -> withBadKey.decryptLayer(hop.keys().privateKey()))
        .isInstanceOf(GeneralSecurityException.class);

    // the padding is not part of the layer
    byte[] otherPadding = packet.clone();
    otherPadding[otherPadding.length - 1] ^= 0x01;
    assertThat(FlaschenpostV2.parse(suite, otherPadding).decryptLayer(hop.keys().privateKey()))
        .isEqualTo(PAYLOAD);
  }

  private static void assertAuthenticationFails(FlaschenpostV2 packet, Hop hop) {
    assertThat(packet).isNotNull();
    assertThatThrownBy(() -> packet.decryptLayer(hop.keys().privateKey()))
        .isInstanceOf(AeadAuthenticationException.class);
  }

  private static void packetBounds(OnionSuite suite) throws Exception {
    Hop hop = Hop.generate(suite);
    int ciphertextLengthOffset = FlaschenpostV2.headerLength(suite) - 4;

    // a full cell: the ciphertext fills the packet completely, no padding
    byte[] largest = new byte[FlaschenpostV2.maxCiphertextLength(suite) - tag(suite)];
    byte[] fullBody = FlaschenpostV2.encryptLayer(suite, hop.keys().publicKey(), hop.id(), largest);
    assertThat(fullBody).hasSize(suite.cellSize() - PREFIX_LEN);
    byte[] full = FlaschenpostV2.buildPacket(suite, 7, hop.id(), fullBody);
    assertThat(full).hasSize(suite.cellSize());
    assertThat(FlaschenpostV2.parse(suite, full).decryptLayer(hop.keys().privateKey()))
        .isEqualTo(largest);

    // one byte more does not fit, one byte less than "tag + command" is no layer
    byte[] tooLarge =
        FlaschenpostV2.encryptLayer(
            suite, hop.keys().publicKey(), hop.id(), new byte[largest.length + 1]);
    assertThatThrownBy(() -> FlaschenpostV2.buildPacket(suite, 7, hop.id(), tooLarge))
        .isInstanceOf(IllegalArgumentException.class);
    byte[] tooSmall =
        new byte
            [FlaschenpostV2.bodyHeaderLength(suite)
                + FlaschenpostV2.minCiphertextLength(suite)
                - 1];
    assertThatThrownBy(() -> FlaschenpostV2.buildPacket(suite, 7, hop.id(), tooSmall))
        .isInstanceOf(IllegalArgumentException.class);
    byte[] smallest =
        FlaschenpostV2.encryptLayer(suite, hop.keys().publicKey(), hop.id(), new byte[1]);
    assertThat(
            FlaschenpostV2.parse(suite, FlaschenpostV2.buildPacket(suite, 7, hop.id(), smallest)))
        .isNotNull();

    // the cell size is exact
    assertThat(FlaschenpostV2.parse(suite, new byte[suite.cellSize() - 1])).isNull();
    assertThat(FlaschenpostV2.parse(suite, Arrays.copyOf(full, suite.cellSize() + 1))).isNull();
    assertThat(FlaschenpostV2.parse(suite, null)).isNull();

    // the ciphertext length field is bounded by the suite's numbers
    byte[] packet = full.clone();
    ByteBuffer.wrap(packet)
        .putInt(ciphertextLengthOffset, FlaschenpostV2.maxCiphertextLength(suite) + 1);
    assertThat(FlaschenpostV2.parse(suite, packet)).isNull();
    ByteBuffer.wrap(packet)
        .putInt(ciphertextLengthOffset, FlaschenpostV2.minCiphertextLength(suite) - 1);
    assertThat(FlaschenpostV2.parse(suite, packet)).isNull();
    ByteBuffer.wrap(packet)
        .putInt(ciphertextLengthOffset, FlaschenpostV2.minCiphertextLength(suite));
    assertThat(FlaschenpostV2.parse(suite, packet)).isNotNull();
  }

  // ---------------------------------------------------------------- onion packet v24

  private static void onionV24(OnionSuite suite) throws Exception {
    Hop hop = Hop.generate(suite);
    byte[] body = OnionPacketV24.encryptLayer(suite, hop.keys().publicKey(), hop.id(), PAYLOAD);
    byte[] packet = OnionPacketV24.buildPacket(suite, 1, hop.id(), body);

    assertThat(packet).hasSize(suite.cellSize());
    OnionPacketV24.Parsed parsed = OnionPacketV24.parse(TestSuites.registry(), packet);
    assertThat(parsed).isInstanceOf(OnionPacketV24.Readable.class);
    OnionPacketV24 read = ((OnionPacketV24.Readable) parsed).packet();
    assertThat(read.getSuite().id()).isEqualTo(suite.id());
    assertThat(read.decryptLayer(hop.keys().privateKey())).isEqualTo(PAYLOAD);
  }

  // ---------------------------------------------------------------- garlic message v2

  private static void garlicWire(OnionSuite suite) throws Exception {
    int nonceLength = suite.aead().nonceLength();
    int publicKeyLength = suite.keyAgreement().publicKeyLength();
    Hop recipient = Hop.generate(suite);
    GMAck ack = new GMAck(4711);
    byte[] expectedPlaintext = garlicPlaintext(ack.getContent());

    GarlicMessage message = garlicFor(suite, recipient);
    message.addGMContent(ack);
    byte[] wire = message.getContent();

    int header = 1 + 4 + KademliaId.ID_LENGTH_BYTES + nonceLength + publicKeyLength + 4;
    assertThat(wire).hasSize(header + expectedPlaintext.length + tag(suite));
    ByteBuffer buffer = ByteBuffer.wrap(wire);
    assertThat(buffer.get()).isEqualTo(GarlicMessage.VERSION);
    assertThat(buffer.getInt()).isEqualTo(wire.length - 5);
    assertThat(KademliaId.fromBuffer(buffer)).isEqualTo(recipient.id());
    buffer.position(buffer.position() + nonceLength);
    byte[] ephemeral = new byte[publicKeyLength];
    buffer.get(ephemeral);
    assertThat(suite.keyAgreement().publicKey(ephemeral).length()).isEqualTo(publicKeyLength);
    assertThat(buffer.getInt()).isEqualTo(expectedPlaintext.length + tag(suite));
    assertThat(buffer.remaining()).isEqualTo(expectedPlaintext.length + tag(suite));

    GarlicMessage parsed = new GarlicMessage(suite, CONTEXT, wire);
    assertThat(parsed.getDestination()).isEqualTo(recipient.id());
    assertThat(parsed.decryptPayload(recipient.keys().privateKey())).isEqualTo(expectedPlaintext);

    // the layer helpers are the same crypto: what the message sealed, openLayer opens
    byte[] nonce = Arrays.copyOfRange(wire, 25, 25 + nonceLength);
    byte[] ciphertext = Arrays.copyOfRange(wire, header, wire.length);
    assertThat(
            GarlicMessage.openLayer(
                suite,
                recipient.keys().privateKey(),
                ephemeral,
                nonce,
                ciphertext,
                recipient.id().getBytes()))
        .isEqualTo(expectedPlaintext);

    // ... and sealLayer with a key pair of our own gives a layer the recipient can open
    KeyPair ownEphemeral = suite.keyAgreement().generateKeyPair();
    byte[] sealed =
        GarlicMessage.sealLayer(
            suite,
            ownEphemeral.privateKey(),
            ownEphemeral.publicKey().bytes(),
            recipient.keys().publicKey(),
            nonce,
            PAYLOAD,
            recipient.id().getBytes());
    assertThat(sealed).hasSize(PAYLOAD.length + tag(suite));
    assertThat(
            GarlicMessage.openLayer(
                suite,
                recipient.keys().privateKey(),
                ownEphemeral.publicKey().bytes(),
                nonce,
                sealed,
                recipient.id().getBytes()))
        .isEqualTo(PAYLOAD);

    // a ciphertext shorter than the suite's tag is rejected while parsing
    byte[] truncated = Arrays.copyOf(wire, header + tag(suite) - 1);
    ByteBuffer.wrap(truncated).putInt(1, truncated.length - 5).putInt(header - 4, tag(suite) - 1);
    assertThatThrownBy(() -> new GarlicMessage(suite, CONTEXT, truncated))
        .isInstanceOf(RuntimeException.class)
        .hasMessageContaining("ciphertext length");
  }

  private static void garlicNested(OnionSuite suite) throws Exception {
    Hop relay = Hop.generate(suite);
    Hop target = Hop.generate(suite);
    GMAck ack = new GMAck(99);

    GarlicMessage inner = garlicFor(suite, target);
    inner.addGMContent(ack);
    GarlicMessage outer = garlicFor(suite, relay);
    outer.addGMContent(inner);
    byte[] wire = outer.getContent();

    GarlicMessage atRelay = new GarlicMessage(suite, CONTEXT, wire);
    byte[] innerWire = singleNestedContent(atRelay.decryptPayload(relay.keys().privateKey()));
    assertThat(innerWire).isEqualTo(inner.getContent());

    GarlicMessage atTarget = new GarlicMessage(suite, CONTEXT, innerWire);
    assertThat(atTarget.getDestination()).isEqualTo(target.id());
    assertThat(singleNestedContent(atTarget.decryptPayload(target.keys().privateKey())))
        .isEqualTo(ack.getContent());
  }

  private static void garlicTamper(OnionSuite suite) throws Exception {
    Hop recipient = Hop.generate(suite);
    Hop other = Hop.generate(suite);
    GarlicMessage message = garlicFor(suite, recipient);
    message.addGMContent(new GMAck(1));
    byte[] wire = message.getContent();
    int nonceOffset = 1 + 4 + KademliaId.ID_LENGTH_BYTES;
    int ciphertextOffset =
        nonceOffset + suite.aead().nonceLength() + suite.keyAgreement().publicKeyLength() + 4;

    // every byte of ciphertext and tag is authenticated
    for (int i = ciphertextOffset; i < wire.length; i++) {
      byte[] tampered = wire.clone();
      tampered[i] ^= 0x01;
      assertGarlicAuthenticationFails(suite, tampered, recipient);
    }
    // the nonce
    byte[] badNonce = wire.clone();
    badNonce[nonceOffset] ^= 0x01;
    assertGarlicAuthenticationFails(suite, badNonce, recipient);
    // the destination is the AAD
    byte[] relabelled = wire.clone();
    relabelled[5] ^= 0x01;
    assertGarlicAuthenticationFails(suite, relabelled, recipient);
    // not our message
    assertGarlicAuthenticationFails(suite, wire, other);

    // a changed ephemeral key never yields the plaintext
    byte[] badKey = wire.clone();
    badKey[nonceOffset + suite.aead().nonceLength() + 1] ^= 0x01;
    GarlicMessage withBadKey = new GarlicMessage(suite, CONTEXT, badKey);
    assertThatThrownBy(() -> withBadKey.decryptPayload(recipient.keys().privateKey()))
        .isInstanceOf(GeneralSecurityException.class);
  }

  private static void assertGarlicAuthenticationFails(OnionSuite suite, byte[] wire, Hop hop) {
    GarlicMessage parsed = new GarlicMessage(suite, CONTEXT, wire);
    assertThatThrownBy(() -> parsed.decryptPayload(hop.keys().privateKey()))
        .isInstanceOf(AeadAuthenticationException.class);
  }

  // ---------------------------------------------------------------- helpers

  private static GarlicMessage garlicFor(OnionSuite suite, Hop recipient) {
    return new GarlicMessage(suite, CONTEXT, recipient.id(), () -> recipient.keys().publicKey());
  }

  private static int tag(OnionSuite suite) {
    return suite.aead().tagLength();
  }

  /** {@code [1 CMD_DELIVER][20 oh_id][4 payload_len][payload]}. */
  private static byte[] deliverPlaintext(byte[] payload) {
    ByteBuffer deliver = ByteBuffer.allocate(1 + KademliaId.ID_LENGTH_BYTES + 4 + payload.length);
    deliver.put(FlaschenpostV2.CMD_DELIVER);
    deliver.put(new KademliaId().getBytes());
    deliver.putInt(payload.length);
    deliver.put(payload);
    return deliver.array();
  }

  /** The plaintext of a garlic message with one nested content: {@code [4 count][4 len][bytes]}. */
  private static byte[] garlicPlaintext(byte[] nested) {
    return ByteBuffer.allocate(8 + nested.length)
        .putInt(1)
        .putInt(nested.length)
        .put(nested)
        .array();
  }

  private static byte[] singleNestedContent(byte[] plaintext) {
    ByteBuffer buffer = ByteBuffer.wrap(plaintext);
    assertThat(buffer.getInt()).isEqualTo(1);
    byte[] nested = new byte[buffer.getInt()];
    buffer.get(nested);
    assertThat(buffer.hasRemaining()).isFalse();
    return nested;
  }
}
