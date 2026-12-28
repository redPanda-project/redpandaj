package im.redpanda.routing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import im.redpanda.crypto.AeadAuthenticationException;
import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.Layer;
import im.redpanda.crypto.suite.OnionSuite;
import im.redpanda.crypto.suite.TestSuites;
import im.redpanda.identity.KademliaId;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.util.Arrays;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/** The suite-tagged onion packet of protocol 24, over every ONION row including {@code 0xFF01}. */
class OnionPacketV24Test {

  private static final byte[] PAYLOAD = "onion payload".getBytes(StandardCharsets.UTF_8);

  /** version, suite_id, packet_id, next_hop. */
  private static final int PREFIX_LEN = 1 + 2 + 4 + 20;

  static Stream<OnionSuite> suites() {
    return TestSuites.registry().shipped(Layer.ONION).stream()
        .map(id -> TestSuites.registry().onion(id).orElseThrow());
  }

  private static OnionSuite suite(String name) {
    return suites().filter(s -> s.name().equals(name)).findFirst().orElseThrow();
  }

  private static OnionPacketV24.Parsed parse(byte[] packet) {
    return OnionPacketV24.parse(TestSuites.registry(), packet);
  }

  private static OnionPacketV24 readable(byte[] packet) {
    OnionPacketV24.Parsed parsed = parse(packet);
    assertThat(parsed).isInstanceOf(OnionPacketV24.Readable.class);
    return ((OnionPacketV24.Readable) parsed).packet();
  }

  private static byte[] packet(OnionSuite suite, KeyPair hop, KademliaId hopId, byte[] plaintext)
      throws GeneralSecurityException {
    return OnionPacketV24.buildPacket(
        suite,
        0x01020304,
        hopId,
        OnionPacketV24.encryptLayer(suite, hop.publicKey(), hopId, plaintext));
  }

  @ParameterizedTest
  @MethodSource("suites")
  void roundTripAtTheCellSize(OnionSuite suite) throws Exception {
    KeyPair hop = suite.keyAgreement().generateKeyPair();
    KademliaId hopId = new KademliaId();

    byte[] packet = packet(suite, hop, hopId, PAYLOAD);

    assertThat(packet).hasSize(suite.cellSize());
    OnionPacketV24 parsed = readable(packet);
    assertThat(parsed.getSuite()).isSameAs(suite);
    assertThat(parsed.getPacketId()).isEqualTo(0x01020304);
    assertThat(parsed.getNextHop()).isEqualTo(hopId);
    assertThat(parsed.decryptLayer(hop.privateKey())).isEqualTo(PAYLOAD);
  }

  /** The layout and the derivation rebuilt with the suite's ports, in both directions. */
  @ParameterizedTest
  @MethodSource("suites")
  void layoutAndKeyDerivationMatchAnIndependentBuild(OnionSuite suite) throws Exception {
    int idHigh = suite.name().equals("O-FAKE") ? 0xFF : 0x02;
    int idLow = suite.name().equals("O-C2") ? 0x02 : 0x01;
    byte[] suiteId = {(byte) idHigh, (byte) idLow};
    KademliaId hopId = new KademliaId();
    KeyPair hop = suite.keyAgreement().generateKeyPair();
    KeyPair ephemeral = suite.keyAgreement().generateKeyPair();
    byte[] ephemeralPub = ephemeral.publicKey().bytes();
    byte[] nonce = new byte[suite.aead().nonceLength()];
    Arrays.fill(nonce, (byte) 7);
    byte[] info =
        ByteBuffer.allocate(14)
            .put("rp-onion-v24".getBytes(StandardCharsets.US_ASCII))
            .put(suiteId)
            .array();
    byte[] key =
        suite
            .kdf()
            .expand(
                suite
                    .kdf()
                    .extract(
                        ephemeralPub,
                        suite.keyAgreement().agree(ephemeral.privateKey(), hop.publicKey())),
                info,
                suite.aead().keyLength());
    byte[] aad = ByteBuffer.allocate(23).put((byte) 3).put(suiteId).put(hopId.getBytes()).array();
    byte[] ciphertext = suite.aead().seal(key, nonce, PAYLOAD, aad);
    ByteBuffer byHand = ByteBuffer.allocate(suite.cellSize());
    byHand.put((byte) 3).put(suiteId).putInt(9).put(hopId.getBytes());
    byHand.put(nonce).put(ephemeralPub).putInt(ciphertext.length).put(ciphertext);

    OnionPacketV24 parsed = readable(byHand.array());
    assertThat(parsed.getSuite()).isSameAs(suite);
    assertThat(parsed.getPacketId()).isEqualTo(9);
    assertThat(parsed.decryptLayer(hop.privateKey())).isEqualTo(PAYLOAD);

    // and what the codec builds has the same fields at the same places
    byte[] built = packet(suite, hop, hopId, PAYLOAD);
    assertThat(Arrays.copyOf(built, 3)).containsExactly(3, idHigh, idLow);
    assertThat(Arrays.copyOfRange(built, 7, PREFIX_LEN)).isEqualTo(hopId.getBytes());
    int ephemeralAt = PREFIX_LEN + nonce.length;
    int lengthAt = ephemeralAt + ephemeralPub.length;
    assertThat(ByteBuffer.wrap(built).getInt(lengthAt)).isEqualTo(ciphertext.length);
    byte[] builtNonce = Arrays.copyOfRange(built, PREFIX_LEN, ephemeralAt);
    byte[] builtEphemeral = Arrays.copyOfRange(built, ephemeralAt, lengthAt);
    byte[] builtKey =
        suite
            .kdf()
            .expand(
                suite
                    .kdf()
                    .extract(
                        builtEphemeral,
                        suite
                            .keyAgreement()
                            .agree(
                                hop.privateKey(), suite.keyAgreement().publicKey(builtEphemeral))),
                info,
                suite.aead().keyLength());
    byte[] builtCiphertext =
        Arrays.copyOfRange(built, lengthAt + 4, lengthAt + 4 + ciphertext.length);
    assertThat(suite.aead().open(builtKey, builtNonce, builtCiphertext, aad)).isEqualTo(PAYLOAD);
  }

  @ParameterizedTest
  @MethodSource("suites")
  void nestedLayersArePeeledUnderOneSuite(OnionSuite suite) throws Exception {
    KeyPair[] keys = new KeyPair[3];
    KademliaId[] ids = new KademliaId[3];
    for (int i = 0; i < 3; i++) {
      keys[i] = suite.keyAgreement().generateKeyPair();
      ids[i] = new KademliaId();
    }
    byte[] deliver = new byte[64];
    deliver[0] = FlaschenpostV2.CMD_DELIVER;
    byte[] body = OnionPacketV24.encryptLayer(suite, keys[2].publicKey(), ids[2], deliver);
    for (int i = 1; i >= 0; i--) {
      byte[] forward =
          ByteBuffer.allocate(21 + body.length)
              .put(FlaschenpostV2.CMD_FORWARD)
              .put(ids[i + 1].getBytes())
              .put(body)
              .array();
      body = OnionPacketV24.encryptLayer(suite, keys[i].publicKey(), ids[i], forward);
    }
    byte[] packet = OnionPacketV24.buildPacket(suite, 1, ids[0], body);

    for (int i = 0; i < 2; i++) {
      OnionPacketV24 parsed = readable(packet);
      byte[] plaintext = parsed.decryptLayer(keys[i].privateKey());
      assertThat(plaintext[0]).isEqualTo(FlaschenpostV2.CMD_FORWARD);
      KademliaId next = KademliaId.fromBuffer(ByteBuffer.wrap(plaintext, 1, 20));
      assertThat(next).isEqualTo(ids[i + 1]);
      packet =
          OnionPacketV24.buildPacket(
              parsed.getSuite(), 2 + i, next, Arrays.copyOfRange(plaintext, 21, plaintext.length));
      assertThat(packet).hasSize(suite.cellSize());
    }
    assertThat(readable(packet).decryptLayer(keys[2].privateKey())).isEqualTo(deliver);
  }

  /** Every byte up to the end of the ciphertext but the packet id is bound; the padding is not. */
  @ParameterizedTest
  @MethodSource("suites")
  void everyByteButPacketIdAndPaddingIsBound(OnionSuite suite) throws Exception {
    KeyPair hop = suite.keyAgreement().generateKeyPair();
    byte[] packet = packet(suite, hop, new KademliaId(), PAYLOAD);
    int end = OnionPacketV24.headerLength(suite) + PAYLOAD.length + suite.aead().tagLength();

    for (int i = 0; i < end; i++) {
      byte[] changed = packet.clone();
      changed[i] ^= 0x01;
      if (i >= 3 && i < 7) {
        assertThat(readable(changed).decryptLayer(hop.privateKey())).isEqualTo(PAYLOAD);
      } else if (parse(changed) instanceof OnionPacketV24.Readable(OnionPacketV24 parsed)) {
        assertThatThrownBy(() -> parsed.decryptLayer(hop.privateKey()))
            .as("byte %d", i)
            .isInstanceOf(GeneralSecurityException.class);
      }
    }
    for (int i = end; i < packet.length; i++) {
      byte[] changed = packet.clone();
      changed[i] ^= 0x01;
      assertThat(readable(changed).decryptLayer(hop.privateKey())).isEqualTo(PAYLOAD);
    }
  }

  @Test
  void aLayerDoesNotOpenUnderTheOtherSuiteOfTheSameShape() throws Exception {
    OnionSuite one = suite("O-C1");
    OnionSuite two = suite("O-C2");
    assertThat(one.cellSize()).isEqualTo(two.cellSize());
    KeyPair hop = one.keyAgreement().generateKeyPair();
    KademliaId hopId = new KademliaId();

    for (OnionSuite sealed : new OnionSuite[] {one, two}) {
      OnionSuite other = sealed == one ? two : one;
      byte[] packet = packet(sealed, hop, hopId, PAYLOAD);
      byte[] relabelled = packet.clone();
      ByteBuffer id = ByteBuffer.wrap(relabelled, 1, 2);
      other.writeId(id);

      OnionPacketV24 parsed = readable(relabelled);
      assertThat(parsed.getSuite()).isSameAs(other);
      assertThatThrownBy(() -> parsed.decryptLayer(hop.privateKey()))
          .isInstanceOf(AeadAuthenticationException.class);
    }
  }

  @ParameterizedTest
  @MethodSource("suites")
  void anotherKeyDoesNotOpenAndTheRightOneStillDoes(OnionSuite suite) throws Exception {
    KeyPair hop = suite.keyAgreement().generateKeyPair();
    OnionPacketV24 parsed = readable(packet(suite, hop, new KademliaId(), PAYLOAD));

    KeyPair other = suite.keyAgreement().generateKeyPair();
    assertThatThrownBy(() -> parsed.decryptLayer(other.privateKey()))
        .isInstanceOf(AeadAuthenticationException.class);
    assertThat(parsed.decryptLayer(hop.privateKey())).isEqualTo(PAYLOAD);
  }

  @Test
  void aDegenerateEphemeralKeyIsRejected() throws Exception {
    OnionSuite suite = suite("O-C1");
    KeyPair hop = suite.keyAgreement().generateKeyPair();
    byte[] packet = packet(suite, hop, new KademliaId(), PAYLOAD);
    int at = PREFIX_LEN + suite.aead().nonceLength();
    Arrays.fill(packet, at, at + suite.keyAgreement().publicKeyLength(), (byte) 0);

    OnionPacketV24 parsed = readable(packet);

    assertThatThrownBy(() -> parsed.decryptLayer(hop.privateKey()))
        .isInstanceOf(java.security.InvalidKeyException.class);
  }

  @Test
  void unknownSuiteAndMalformedPacketsAreToldApart() throws Exception {
    OnionSuite fake = suite("O-FAKE");
    KeyPair hop = fake.keyAgreement().generateKeyPair();
    byte[] packet = packet(fake, hop, new KademliaId(), PAYLOAD);

    // a suite this build does not ship, whatever the size
    assertThat(OnionPacketV24.parse(TestSuites.standardRegistry(), packet))
        .isEqualTo(OnionPacketV24.Rejected.UNKNOWN_SUITE);
    assertThat(parse(new byte[] {3, 0x7F, 0x7F})).isEqualTo(OnionPacketV24.Rejected.UNKNOWN_SUITE);

    byte[] protocol23 = packet.clone();
    protocol23[0] = FlaschenpostV2.VERSION;
    for (byte[] bad :
        new byte[][] {
          null,
          new byte[0],
          new byte[] {3, (byte) 0xFF},
          protocol23,
          Arrays.copyOf(packet, fake.cellSize() - 1),
          Arrays.copyOf(packet, fake.cellSize() + 1),
          Arrays.copyOf(packet, suite("O-C1").cellSize())
        }) {
      assertThat(parse(bad)).isEqualTo(OnionPacketV24.Rejected.MALFORMED);
    }
  }

  @ParameterizedTest
  @MethodSource("suites")
  void lengthsAreBounded(OnionSuite suite) throws Exception {
    KeyPair hop = suite.keyAgreement().generateKeyPair();
    KademliaId hopId = new KademliaId();
    int tag = suite.aead().tagLength();
    byte[] largest = new byte[OnionPacketV24.maxCiphertextLength(suite) - tag];

    byte[] full = packet(suite, hop, hopId, largest);
    assertThat(readable(full).decryptLayer(hop.privateKey())).isEqualTo(largest);

    byte[] tooLarge =
        OnionPacketV24.encryptLayer(suite, hop.publicKey(), hopId, new byte[largest.length + 1]);
    assertThatThrownBy(() -> OnionPacketV24.buildPacket(suite, 1, hopId, tooLarge))
        .isInstanceOf(IllegalArgumentException.class);
    int smallestBody =
        OnionPacketV24.bodyHeaderLength(suite) + OnionPacketV24.minCiphertextLength(suite);
    assertThatThrownBy(
            () -> OnionPacketV24.buildPacket(suite, 1, hopId, new byte[smallestBody - 1]))
        .isInstanceOf(IllegalArgumentException.class);
    assertThat(OnionPacketV24.buildPacket(suite, 1, hopId, new byte[smallestBody]))
        .hasSize(suite.cellSize());

    int lengthAt = OnionPacketV24.headerLength(suite) - 4;
    for (int length :
        new int[] {
          -1,
          Integer.MAX_VALUE,
          OnionPacketV24.minCiphertextLength(suite) - 1,
          OnionPacketV24.maxCiphertextLength(suite) + 1
        }) {
      byte[] changed = full.clone();
      ByteBuffer.wrap(changed).putInt(lengthAt, length);
      assertThat(parse(changed)).isEqualTo(OnionPacketV24.Rejected.MALFORMED);
    }
    byte[] minimal = full.clone();
    ByteBuffer.wrap(minimal).putInt(lengthAt, OnionPacketV24.minCiphertextLength(suite));
    assertThat(parse(minimal)).isInstanceOf(OnionPacketV24.Readable.class);
  }

  @Test
  void theReplayKeyNamesSuiteEphemeralKeyAndNonce() throws Exception {
    OnionSuite suite = suite("O-C1");
    KeyPair hop = suite.keyAgreement().generateKeyPair();
    byte[] packet = packet(suite, hop, new KademliaId(), PAYLOAD);
    int nonceLength = suite.aead().nonceLength();
    int publicKeyLength = suite.keyAgreement().publicKeyLength();

    byte[] key = readable(packet).layerReplayKey();

    assertThat(key)
        .isEqualTo(
            ByteBuffer.allocate(2 + publicKeyLength + nonceLength)
                .put((byte) 0x02)
                .put((byte) 0x01)
                .put(packet, PREFIX_LEN + nonceLength, publicKeyLength)
                .put(packet, PREFIX_LEN, nonceLength)
                .array());
    byte[] relabelled = packet.clone();
    suite("O-C2").writeId(ByteBuffer.wrap(relabelled, 1, 2));
    assertThat(readable(relabelled).layerReplayKey()).isNotEqualTo(key);
  }
}
