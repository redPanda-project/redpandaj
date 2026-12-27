package im.redpanda.transport.v24;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.ByteString;
import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.SignatureBlock;
import im.redpanda.crypto.identity.Fingerprint;
import im.redpanda.crypto.proto.Alert;
import im.redpanda.crypto.proto.ClientHello;
import im.redpanda.crypto.proto.Finished;
import im.redpanda.crypto.proto.Identity;
import im.redpanda.crypto.proto.NeedBundle;
import im.redpanda.crypto.proto.PolicyOffer;
import im.redpanda.crypto.proto.ServerHello;
import im.redpanda.crypto.proto.Signature;
import im.redpanda.crypto.proto.Verify;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.Test;

class HandshakeCodecV24Test {

  private static final byte[] NONCE = filled(32, 0xAA);
  private static final String NONCE_HEX = "aa".repeat(32);
  private static final int H1 = 0x0111;
  private static final int H2 = 0x0112;
  private static final int CIPHERTEXT_LENGTH = 4;

  // ----- field numbers ------------------------------------------------------------------------

  @Test
  void clientHelloUsesTheFieldNumbersOfTheWire() throws HandshakeRejectedV24 {
    byte[] body =
        HandshakeCodecV24.encodeClientHello(
            new HandshakeCodecV24.Offer(true, List.of(H1, H2), 7, NONCE, new byte[] {1, 2}, 59558));

    // 1: client_type, 2: suites (packed), 3: epoch, 4: nonce, 5: share, 6: key, 7: port
    assertThat(hex(body))
        .isEqualTo(
            "0801"
                + "120491029202"
                + "1807"
                + "2220"
                + NONCE_HEX
                + "289102"
                + "32020102"
                + "38a6d103");
    HandshakeCodecV24.Offer offer = HandshakeCodecV24.decodeClientHello(body);
    assertThat(offer.lightClient()).isTrue();
    assertThat(offer.suites()).containsExactly(H1, H2);
    assertThat(offer.shareSuite()).isEqualTo(H1);
    assertThat(offer.policyEpoch()).isEqualTo(7);
    assertThat(offer.nonce()).isEqualTo(NONCE);
    assertThat(offer.kemPublic()).containsExactly(1, 2);
    assertThat(offer.listenPort()).isEqualTo(59558);
  }

  @Test
  void serverHelloUsesTheFieldNumbersOfTheWire() throws HandshakeRejectedV24 {
    byte[] body =
        HandshakeCodecV24.encodeServerHello(
            new HandshakeCodecV24.Answer(H1, List.of(H1, H2), 7, NONCE, new byte[] {1, 2, 3, 4}));

    assertThat(hex(body))
        .isEqualTo("089102" + "120491029202" + "1807" + "2220" + NONCE_HEX + "2a0401020304");
    HandshakeCodecV24.Answer answer = decodeServerHello(body);
    assertThat(answer.selectedSuite()).isEqualTo(H1);
    assertThat(answer.suites()).containsExactly(H1, H2);
    assertThat(answer.policyEpoch()).isEqualTo(7);
    assertThat(answer.kemCiphertext()).containsExactly(1, 2, 3, 4);
    assertThat(hex(ServerHello.newBuilder().setRetry(true).build().toByteArray()))
        .isEqualTo("3001");
  }

  @Test
  void theOtherMessagesUseTheFieldNumbersOfTheWire() {
    ByteString one = ByteString.copyFrom(new byte[] {1});
    assertThat(hex(PolicyOffer.newBuilder().setSignedPolicy(one).build().toByteArray()))
        .isEqualTo("0a0101");
    assertThat(hex(Identity.newBuilder().setSignedKeyBundle(one).build().toByteArray()))
        .isEqualTo("0a0101");
    assertThat(hex(Identity.newBuilder().setKeyBundleRef(one).build().toByteArray()))
        .isEqualTo("120101");
    assertThat(NeedBundle.getDefaultInstance().toByteArray()).isEmpty();
    assertThat(NeedBundle.getDescriptor().getFields()).isEmpty();
    assertThat(
            hex(
                Verify.newBuilder()
                    .setTranscriptSig(im.redpanda.crypto.proto.SignatureBlock.getDefaultInstance())
                    .build()
                    .toByteArray()))
        .isEqualTo("0a00");
    assertThat(hex(Finished.newBuilder().setMac(one).build().toByteArray())).isEqualTo("0a0101");
    assertThat(hex(Alert.newBuilder().setCode(2).setSignedPolicy(one).build().toByteArray()))
        .isEqualTo("0802120101");
  }

  // ----- ClientHello --------------------------------------------------------------------------

  @Test
  void clientHelloValueRules() throws HandshakeRejectedV24 {
    for (int type : new int[] {0, 1}) {
      HandshakeCodecV24.decodeClientHello(client().setClientType(type).build().toByteArray());
    }
    rejectsClient(client().setClientType(2), HandshakeFailureV24.BAD_CLIENT_TYPE);
    rejectsClient(client().setClientType(-1), HandshakeFailureV24.BAD_CLIENT_TYPE);

    rejectsClient(client().setNonce(bytes(31)), HandshakeFailureV24.BAD_NONCE);
    rejectsClient(client().setNonce(bytes(33)), HandshakeFailureV24.BAD_NONCE);

    accepts(client().setPolicyEpoch(1));
    accepts(client().setPolicyEpoch(Long.MAX_VALUE));
    rejectsClient(client().setPolicyEpoch(0), HandshakeFailureV24.BAD_POLICY_EPOCH);
    rejectsClient(client().setPolicyEpoch(Long.MIN_VALUE), HandshakeFailureV24.BAD_POLICY_EPOCH);

    accepts(client().setListenPort(0));
    accepts(client().setListenPort(65535));
    rejectsClient(client().setListenPort(65536), HandshakeFailureV24.BAD_LISTEN_PORT);
    rejectsClient(client().setListenPort(-1), HandshakeFailureV24.BAD_LISTEN_PORT);

    rejectsClient(client().setShareSuite(H2), HandshakeFailureV24.BAD_SHARE_SUITE);
  }

  @Test
  void clientHelloSuiteListRules() throws HandshakeRejectedV24 {
    accepts(suites(IntStream.rangeClosed(1, 16).boxed().toList()));
    accepts(suites(List.of(0xFFFF)));
    accepts(suites(List.of(0)));

    rejectsClient(client().clearSuites(), HandshakeFailureV24.BAD_SUITE_LIST);
    rejectsClient(
        suites(IntStream.rangeClosed(1, 17).boxed().toList()), HandshakeFailureV24.BAD_SUITE_LIST);
    rejectsClient(suites(List.of(H1, 0x1_0000)), HandshakeFailureV24.BAD_SUITE_ID);
    rejectsClient(suites(List.of(H1, -1)), HandshakeFailureV24.BAD_SUITE_ID);
    rejectsClient(suites(List.of(H1, H2, H1)), HandshakeFailureV24.DUPLICATE_SUITE);
  }

  // ----- ServerHello --------------------------------------------------------------------------

  @Test
  void serverHelloValueRules() throws HandshakeRejectedV24 {
    decodeServerHello(server().build().toByteArray());

    // a retry selects another offered suite than the one of the key share, without a ciphertext
    rejectsServer(server().setRetry(true), HandshakeFailureV24.BAD_SELECTED_SUITE);
    rejectsServer(
        server().setRetry(true).setSelectedSuite(H2).addSuites(H2),
        HandshakeFailureV24.KEM_WRONG_LENGTH);
    decodeServerHello(
        server()
            .setRetry(true)
            .setSelectedSuite(H2)
            .addSuites(H2)
            .clearKemCiphertext()
            .build()
            .toByteArray());
    rejectsServer(server().setNonce(bytes(31)), HandshakeFailureV24.BAD_NONCE);
    rejectsServer(server().setPolicyEpoch(0), HandshakeFailureV24.BAD_POLICY_EPOCH);
    // offered, but not the suite of the key share
    rejectsServer(
        server().addSuites(H2).setSelectedSuite(H2), HandshakeFailureV24.BAD_SELECTED_SUITE);
    // never offered
    rejectsServer(
        server().addSuites(0x0113).setSelectedSuite(0x0113),
        HandshakeFailureV24.BAD_SELECTED_SUITE);
    rejectsServer(server().clearSuites().addSuites(H2), HandshakeFailureV24.BAD_SELECTED_SUITE);
    rejectsServer(server().clearSuites(), HandshakeFailureV24.BAD_SUITE_LIST);
    rejectsServer(server().addSuites(H1), HandshakeFailureV24.DUPLICATE_SUITE);
    rejectsServer(server().addSuites(0x1_0000), HandshakeFailureV24.BAD_SUITE_ID);
    rejectsServer(
        server().setKemCiphertext(bytes(CIPHERTEXT_LENGTH - 1)),
        HandshakeFailureV24.KEM_WRONG_LENGTH);
    rejectsServer(
        server().setKemCiphertext(bytes(CIPHERTEXT_LENGTH + 1)),
        HandshakeFailureV24.KEM_WRONG_LENGTH);
  }

  /** The node lists it and it is not the one of the key share, but the dialer never offered it. */
  @Test
  void aRetryToASuiteThatWasNotOfferedIsRefused() {
    rejectsServer(
        server().setRetry(true).setSelectedSuite(0x0113).addSuites(0x0113).clearKemCiphertext(),
        HandshakeFailureV24.BAD_SELECTED_SUITE);
  }

  // ----- Identity, Verify, Finished, empty bodies ---------------------------------------------

  @Test
  void aBundleRefIsFingerprintAndSeq() throws HandshakeRejectedV24 {
    Fingerprint fingerprint = new Fingerprint(filled(32, 0x11));
    byte[] body =
        HandshakeCodecV24.encodeBundleRef(new HandshakeCodecV24.BundleRef(fingerprint, 258));

    assertThat(hex(body)).isEqualTo("1228" + "11".repeat(32) + "0000000000000102");
    assertThat(HandshakeCodecV24.decodeBundleRef(body))
        .isEqualTo(new HandshakeCodecV24.BundleRef(fingerprint, 258));
    for (long seq : new long[] {1, Long.MAX_VALUE}) {
      HandshakeCodecV24.decodeBundleRef(ref(32, seq));
    }
    for (byte[] bad :
        List.of(
            ref(32, 0),
            ref(32, -1),
            ref(31, 1),
            ref(33, 1),
            new byte[0],
            Identity.newBuilder().setSignedKeyBundle(bytes(40)).build().toByteArray(),
            Identity.newBuilder()
                .setSignedKeyBundle(bytes(1))
                .setKeyBundleRef(refBytes(32, 1))
                .build()
                .toByteArray())) {
      rejects(() -> HandshakeCodecV24.decodeBundleRef(bad), HandshakeFailureV24.BAD_IDENTITY);
    }
  }

  @Test
  void aDeliveredBundleIsTheBundleAlone() throws HandshakeRejectedV24 {
    byte[] body = HandshakeCodecV24.encodeBundle(new byte[] {4, 5});

    assertThat(HandshakeCodecV24.decodeBundle(body)).containsExactly(4, 5);
    for (byte[] bad :
        List.of(
            new byte[0],
            ref(32, 1),
            Identity.newBuilder()
                .setSignedKeyBundle(bytes(1))
                .setKeyBundleRef(refBytes(32, 1))
                .build()
                .toByteArray())) {
      rejects(() -> HandshakeCodecV24.decodeBundle(bad), HandshakeFailureV24.BAD_IDENTITY);
    }
  }

  @Test
  void verifyCarriesAnAscendingSignatureBlock() throws HandshakeRejectedV24 {
    SignatureBlock block =
        new SignatureBlock(
            List.of(
                new SignatureBlock.Entry(AlgId.of(0x0201), new byte[] {1}),
                new SignatureBlock.Entry(AlgId.of(0x0203), new byte[] {2})));
    byte[] body = HandshakeCodecV24.encodeVerify(block);

    assertThat(HandshakeCodecV24.decodeVerify(body, 8)).isEqualTo(block);
    for (byte[] bad :
        List.of(
            new byte[0],
            verify(),
            verify(0x0203, 0x0201),
            verify(0x0201, 0x0201),
            verify(0x1_0000))) {
      rejects(
          () -> HandshakeCodecV24.decodeVerify(bad, 8), HandshakeFailureV24.BAD_SIGNATURE_BLOCK);
    }
  }

  @Test
  void finishedCarriesAMacOfTheHashLength() throws HandshakeRejectedV24 {
    byte[] mac = filled(48, 3);

    assertThat(HandshakeCodecV24.decodeFinished(HandshakeCodecV24.encodeFinished(mac), 48))
        .isEqualTo(mac);
    for (int length : new int[] {0, 47, 49}) {
      byte[] body = HandshakeCodecV24.encodeFinished(new byte[length]);
      rejects(() -> HandshakeCodecV24.decodeFinished(body, 48), HandshakeFailureV24.MAC_MISMATCH);
    }
  }

  @Test
  void needBundlePingAndPongHaveNoBody() throws HandshakeRejectedV24 {
    HandshakeCodecV24.requireEmpty(new byte[0]);
    rejects(() -> HandshakeCodecV24.requireEmpty(new byte[1]), HandshakeFailureV24.BODY_NOT_EMPTY);
  }

  @Test
  void bytesThatAreNotProtobufAreRejected() {
    byte[] broken = {0x0a, 0x7f};
    for (ThrowingCallable decode :
        List.<ThrowingCallable>of(
            () -> HandshakeCodecV24.decodeClientHello(broken),
            () -> decodeServerHello(broken),
            () -> HandshakeCodecV24.decodeBundleRef(broken),
            () -> HandshakeCodecV24.decodeBundle(broken),
            () -> HandshakeCodecV24.decodeVerify(broken, 8),
            () -> HandshakeCodecV24.decodeFinished(broken, 32))) {
      rejects(decode, HandshakeFailureV24.MALFORMED_MESSAGE);
    }
  }

  @Test
  void unknownFieldsAreIgnored() throws HandshakeRejectedV24 {
    byte[] hello = client().build().toByteArray();
    byte[] extended = Arrays.copyOf(hello, hello.length + 3);
    // field 100, varint 1
    extended[hello.length] = (byte) 0xa0;
    extended[hello.length + 1] = 0x06;
    extended[hello.length + 2] = 0x01;

    assertThat(HandshakeCodecV24.decodeClientHello(extended).suites()).containsExactly(H1, H2);
  }

  @Test
  void anOfferWithoutASuiteCannotBeBuilt() {
    assertThatThrownBy(
            () -> new HandshakeCodecV24.Offer(false, List.of(), 1, NONCE, new byte[1], 0))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("no suite to offer");
  }

  // ----- what protobuf parsing does before the rules ------------------------------------------

  @Test
  void aUint32KeepsTheLow32Bits() throws HandshakeRejectedV24 {
    // client_type 2^32+1, one more suite 2^32+0x0113, listen_port 2^32+80
    byte[] body =
        with(
            client().build().toByteArray(),
            "08" + "8180808010" + "10" + "9382808010" + "38" + "d080808010");

    HandshakeCodecV24.Offer offer = HandshakeCodecV24.decodeClientHello(body);

    assertThat(offer.lightClient()).isTrue();
    assertThat(offer.suites()).containsExactly(H1, H2, 0x0113);
    assertThat(offer.listenPort()).isEqualTo(80);
  }

  @Test
  void repeatedNumbersAreReadPackedUnpackedAndMixed() throws HandshakeRejectedV24 {
    // the two suites of client() are packed; then 0x0113 unpacked and 0x0114 packed
    byte[] body = with(client().build().toByteArray(), "10" + "9302" + "1202" + "9402");

    assertThat(HandshakeCodecV24.decodeClientHello(body).suites())
        .containsExactly(H1, H2, 0x0113, 0x0114);
  }

  @Test
  void theLastOccurrenceOfAScalarFieldWins() throws HandshakeRejectedV24 {
    byte[] hello = client().build().toByteArray();

    // policy_epoch 0, then 9
    HandshakeCodecV24.Offer offer =
        HandshakeCodecV24.decodeClientHello(with(hello, "1800" + "1809"));

    assertThat(offer.policyEpoch()).isEqualTo(9);
    rejects(
        () -> HandshakeCodecV24.decodeClientHello(with(hello, "1800")),
        HandshakeFailureV24.BAD_POLICY_EPOCH);
  }

  @Test
  void retryIsZeroOrOne() throws HandshakeRejectedV24 {
    byte[] hello = server().build().toByteArray();

    decodeServerHello(with(hello, "3000"));
    rejects(() -> decodeServerHello(with(hello, "3001")), HandshakeFailureV24.BAD_SELECTED_SUITE);
  }

  @Test
  void anEmptyBytesFieldCountsAsNotSet() throws HandshakeRejectedV24 {
    byte[] body = with(ref(32, 1), "0a00");

    assertThat(HandshakeCodecV24.decodeBundleRef(body).seq()).isEqualTo(1);
    rejects(
        () -> HandshakeCodecV24.decodeBundleRef(with(ref(32, 1), "0a0101")),
        HandshakeFailureV24.BAD_IDENTITY);
  }

  @Test
  void aBytesFieldWithAnotherWireTypeIsAnUnknownField() throws HandshakeRejectedV24 {
    // signed_key_bundle (1) as a varint
    byte[] body = with(ref(32, 1), "0801");

    assertThat(HandshakeCodecV24.decodeBundleRef(body).seq()).isEqualTo(1);
  }

  @Test
  void aNumberWithAFixedWidthWireTypeIsAnUnknownField() throws HandshakeRejectedV24 {
    // policy_epoch (3) as fixed64 9, listen_port (7) as fixed32 80
    byte[] body =
        with(client().build().toByteArray(), "19" + "0900000000000000" + "3d" + "50000000");

    HandshakeCodecV24.Offer offer = HandshakeCodecV24.decodeClientHello(body);

    assertThat(offer.policyEpoch()).isEqualTo(1);
    assertThat(offer.listenPort()).isZero();
  }

  @Test
  void aMessageFieldThatOccursTwiceIsMerged() throws HandshakeRejectedV24 {
    byte[] body = with(verify(0x0201), HexFormat.of().formatHex(verify(0x0203)));

    assertThat(HandshakeCodecV24.decodeVerify(body, 8).size()).isEqualTo(2);
  }

  // ----- helpers ------------------------------------------------------------------------------

  /** Ten bytes, the tenth with the continuation bit: protobuf-java ends a 64-bit varint there. */
  private static final String LONG_VARINT = "80".repeat(9) + "81";

  /** Unknown field 15 with such a varint. */
  private static final String UNKNOWN_LONG = "78" + LONG_VARINT;

  private interface Decoding {
    void decode(byte[] body) throws HandshakeRejectedV24;
  }

  @Test
  void everyMessageRefusesAVarintOfMoreThanTenBytes() throws Exception {
    byte[] clientHello = client().build().toByteArray();
    byte[] serverHello = server().build().toByteArray();
    byte[] mac = bytes(32).toByteArray();
    Signature signature = Signature.newBuilder().setAlgId(1).setSig(bytes(1)).build();
    String sig = hex(signature.toByteArray());
    Decoding clientHellos = HandshakeCodecV24::decodeClientHello;
    Decoding secondHellos = HandshakeCodecV24::decodeSecondClientHello;
    Decoding serverHellos = HandshakeCodecV24Test::decodeServerHello;
    Decoding offers = HandshakeCodecV24::decodePolicyOffer;
    Decoding alerts = HandshakeCodecV24::decodeAlert;
    Decoding refs = HandshakeCodecV24::decodeBundleRef;
    Decoding bundles = HandshakeCodecV24::decodeBundle;
    Decoding verifies = body -> HandshakeCodecV24.decodeVerify(body, 2);
    Decoding finisheds = body -> HandshakeCodecV24.decodeFinished(body, mac.length);
    var table =
        List.of(
            Map.entry(clientHellos, with(clientHello, UNKNOWN_LONG)),
            Map.entry(clientHellos, with(clientHello, "18" + LONG_VARINT + "1807")),
            Map.entry(secondHellos, with(clientHello, UNKNOWN_LONG)),
            Map.entry(serverHellos, with(serverHello, UNKNOWN_LONG)),
            Map.entry(serverHellos, with(serverHello, "18" + LONG_VARINT + "1807")),
            Map.entry(serverHellos, with(serverHello, "30" + LONG_VARINT + "3000")),
            Map.entry(offers, with(new byte[0], UNKNOWN_LONG)),
            Map.entry(alerts, with(new byte[0], UNKNOWN_LONG)),
            Map.entry(refs, with(ref(32, 1), UNKNOWN_LONG)),
            Map.entry(bundles, with(HandshakeCodecV24.encodeBundle(mac), UNKNOWN_LONG)),
            Map.entry(verifies, with(verify(1), UNKNOWN_LONG)),
            // in the SignatureBlock and in its Signature
            Map.entry(verifies, delimited("0a", hex(delimited("0a", sig)) + UNKNOWN_LONG)),
            Map.entry(verifies, delimited("0a", hex(delimited("0a", sig + UNKNOWN_LONG)))),
            Map.entry(finisheds, with(HandshakeCodecV24.encodeFinished(mac), UNKNOWN_LONG)));

    for (var row : table) {
      assertThatThrownBy(() -> row.getKey().decode(row.getValue()))
          .as(hex(row.getValue()))
          .isInstanceOfSatisfying(
              HandshakeRejectedV24.class,
              e -> assertThat(e.failure()).isEqualTo(HandshakeFailureV24.MALFORMED_MESSAGE));
    }
    // a NeedBundle has no body, so none with a varint
    rejects(
        () -> HandshakeCodecV24.requireEmpty(with(new byte[0], UNKNOWN_LONG)),
        HandshakeFailureV24.BODY_NOT_EMPTY);
  }

  /** A length-delimited field of less than 128 bytes; {@code tag} and {@code value} in hex. */
  private static byte[] delimited(String tag, String value) {
    return HexFormat.of()
        .parseHex(tag + HexFormat.of().toHexDigits((byte) (value.length() / 2)) + value);
  }

  private static byte[] with(byte[] body, String appendedHex) {
    return HexFormat.of().parseHex(hex(body) + appendedHex);
  }

  private static ClientHello.Builder client() {
    return ClientHello.newBuilder()
        .addSuites(H1)
        .addSuites(H2)
        .setPolicyEpoch(1)
        .setNonce(ByteString.copyFrom(NONCE))
        .setShareSuite(H1)
        .setKemPublic(bytes(8));
  }

  private static ClientHello.Builder suites(List<Integer> suites) {
    return client().clearSuites().addAllSuites(suites).setShareSuite(suites.get(0));
  }

  private static ServerHello.Builder server() {
    return ServerHello.newBuilder()
        .setSelectedSuite(H1)
        .addSuites(H1)
        .setPolicyEpoch(1)
        .setNonce(ByteString.copyFrom(NONCE))
        .setKemCiphertext(bytes(CIPHERTEXT_LENGTH));
  }

  private static HandshakeCodecV24.Answer decodeServerHello(byte[] body)
      throws HandshakeRejectedV24 {
    return HandshakeCodecV24.decodeServerHello(body, List.of(H1, H2), H1, CIPHERTEXT_LENGTH);
  }

  private static void accepts(ClientHello.Builder hello) throws HandshakeRejectedV24 {
    HandshakeCodecV24.decodeClientHello(hello.build().toByteArray());
  }

  private static void rejectsClient(ClientHello.Builder hello, HandshakeFailureV24 reason) {
    rejects(() -> HandshakeCodecV24.decodeClientHello(hello.build().toByteArray()), reason);
  }

  private static void rejectsServer(ServerHello.Builder hello, HandshakeFailureV24 reason) {
    rejects(() -> decodeServerHello(hello.build().toByteArray()), reason);
  }

  private static void rejects(ThrowingCallable call, HandshakeFailureV24 reason) {
    assertThatThrownBy(call)
        .isInstanceOfSatisfying(
            HandshakeRejectedV24.class, e -> assertThat(e.failure()).isEqualTo(reason));
  }

  private static ByteString refBytes(int fingerprintLength, long seq) {
    return ByteString.copyFrom(filled(fingerprintLength, 1))
        .concat(ByteString.copyFrom(java.nio.ByteBuffer.allocate(8).putLong(0, seq)));
  }

  private static byte[] ref(int fingerprintLength, long seq) {
    return Identity.newBuilder()
        .setKeyBundleRef(refBytes(fingerprintLength, seq))
        .build()
        .toByteArray();
  }

  private static byte[] verify(int... algIds) {
    var block = im.redpanda.crypto.proto.SignatureBlock.newBuilder();
    for (int algId : algIds) {
      block.addSigs(Signature.newBuilder().setAlgId(algId).setSig(bytes(1)));
    }
    return Verify.newBuilder().setTranscriptSig(block).build().toByteArray();
  }

  private static ByteString bytes(int length) {
    return ByteString.copyFrom(new byte[length]);
  }

  private static byte[] filled(int length, int value) {
    byte[] bytes = new byte[length];
    Arrays.fill(bytes, (byte) value);
    return bytes;
  }

  private static String hex(byte[] bytes) {
    return HexFormat.of().formatHex(bytes);
  }
}
