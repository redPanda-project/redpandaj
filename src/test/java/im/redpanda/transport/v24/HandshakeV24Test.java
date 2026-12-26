package im.redpanda.transport.v24;

import static im.redpanda.transport.v24.FrameTypeV24.ALERT;
import static im.redpanda.transport.v24.FrameTypeV24.CLIENT_HELLO;
import static im.redpanda.transport.v24.FrameTypeV24.FINISHED;
import static im.redpanda.transport.v24.FrameTypeV24.IDENTITY;
import static im.redpanda.transport.v24.FrameTypeV24.NEED_BUNDLE;
import static im.redpanda.transport.v24.FrameTypeV24.PING;
import static im.redpanda.transport.v24.FrameTypeV24.PONG;
import static im.redpanda.transport.v24.FrameTypeV24.SERVER_HELLO;
import static im.redpanda.transport.v24.FrameTypeV24.VERIFY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.ByteString;
import im.redpanda.crypto.SuiteId;
import im.redpanda.crypto.identity.IdentitySpeaker;
import im.redpanda.crypto.identity.TestSpeakers;
import im.redpanda.crypto.proto.ClientHello;
import im.redpanda.crypto.proto.ServerHello;
import im.redpanda.transport.v24.Handshakes.Delivery;
import im.redpanda.transport.v24.Handshakes.End;
import im.redpanda.transport.v24.Handshakes.Party;
import im.redpanda.transport.v24.Handshakes.Wire;
import java.security.GeneralSecurityException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.Consumer;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class HandshakeV24Test {

  private static final SuiteId L_H1 = SuiteId.of(0x0111);
  private static final SuiteId L_H2 = SuiteId.of(0x0112);

  private static final TestSpeakers SPEAKERS = new TestSpeakers();
  private static final TestSpeakers.Node ALICE = SPEAKERS.node();
  private static final TestSpeakers.Node BOB = SPEAKERS.node();

  private static Party alice(SuiteId... suites) {
    return new Party(SPEAKERS, ALICE.speaker(), suites.length == 0 ? new SuiteId[] {L_H1} : suites);
  }

  private static Party bob(SuiteId... suites) {
    return new Party(SPEAKERS, BOB.speaker(), suites.length == 0 ? new SuiteId[] {L_H1} : suites);
  }

  static Stream<Arguments> suitesAndCaches() {
    return Handshakes.kemSuites().stream()
        .flatMap(
            suite ->
                Stream.of(false, true)
                    .flatMap(
                        dialerKnows ->
                            Stream.of(false, true)
                                .map(
                                    acceptorKnows ->
                                        Arguments.of(suite, dialerKnows, acceptorKnows))));
  }

  @Test
  void theSuitesUnderTestAreTheShippedRowsAndTheFakeOne() {
    assertThat(Handshakes.kemSuites()).contains(L_H1, L_H2, SuiteId.of(0xFF01)).hasSize(3);
  }

  @ParameterizedTest
  @MethodSource("suitesAndCaches")
  void twoNodesEndWithEachOthersFingerprintAndWorkingKeys(
      SuiteId suite, boolean dialerKnows, boolean acceptorKnows) {
    for (Delivery delivery : Delivery.values()) {
      Party dialer = alice(suite);
      Party acceptor = bob(suite);
      if (dialerKnows) {
        dialer.knows(acceptor.speaker);
      }
      if (acceptorKnows) {
        acceptor.knows(dialer.speaker);
      }
      Wire wire = Wire.of(dialer, acceptor);
      wire.delivery = delivery;

      wire.run();

      assertThat(wire.dialer.failure).isNull();
      assertThat(wire.acceptor.failure).isNull();
      assertThat(wire.dialer.link.peer()).contains(BOB.speaker().fingerprint());
      assertThat(wire.acceptor.link.peer()).contains(ALICE.speaker().fingerprint());
      assertThat(needBundles(wire.acceptor)).isEqualTo(dialerKnows ? 0 : 1);
      assertThat(needBundles(wire.dialer)).isEqualTo(acceptorKnows ? 0 : 1);
      trafficFlows(wire);
      assertThat(dialer.kem.generated).isOne();
      assertThat(dialer.kem.decapsulated).isOne();
      assertThat(acceptor.kem.encapsulated).isOne();
    }
  }

  @ParameterizedTest
  @MethodSource("kemSuites")
  void aLightClientAuthenticatesTheNodeAndShowsNoIdentity(SuiteId suite) {
    for (Delivery delivery : Delivery.values()) {
      for (boolean knows : new boolean[] {false, true}) {
        Party client = new Party(SPEAKERS, null, suite);
        Party acceptor = bob(suite);
        if (knows) {
          client.knows(acceptor.speaker);
        }
        Wire wire = Wire.light(client, acceptor);
        wire.delivery = delivery;

        wire.run();

        assertThat(wire.dialer.failure).isNull();
        assertThat(wire.acceptor.failure).isNull();
        assertThat(wire.dialer.link.peer()).contains(BOB.speaker().fingerprint());
        assertThat(wire.acceptor.link.peer()).isEmpty();
        assertThat(wire.dialer.link.maySend()).isTrue();
        assertThat(wire.acceptor.received)
            .extracting(frame -> frame[0])
            .doesNotContain(IDENTITY, VERIFY);
        wire.dialer.send(PING);
        wire.pump();
        assertThat(wire.acceptor.traffic).containsExactly(EstablishedV24.Kind.PING);
        trafficFlows(wire);
      }
    }
  }

  static List<SuiteId> kemSuites() {
    return Handshakes.kemSuites();
  }

  @Test
  void aDialingNodeSendsAtOnceAndLearnsFromTheFirstFrameThatItIsAccepted() {
    Wire wire = Wire.of(alice(), bob().knows(ALICE.speaker())).run();

    assertThat(wire.dialer.link.maySend()).isTrue();
    assertThat(wire.dialer.link.trafficReceived()).isFalse();
    wire.dialer.send(PING);
    wire.pump();
    assertThat(wire.acceptor.traffic).containsExactly(EstablishedV24.Kind.PING);
    assertThat(wire.dialer.link.trafficReceived()).isFalse();
    wire.acceptor.send(PONG);
    wire.pump();
    assertThat(wire.dialer.link.trafficReceived()).isTrue();
    assertThatThrownBy(() -> wire.dialer.link.seal(FINISHED, new byte[0]))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void aNeedBundleIsNoTrafficFrame() {
    Wire wire = Wire.of(alice(), bob()).run();

    assertThat(needBundles(wire.dialer)).isOne();
    assertThat(wire.dialer.link.trafficReceived()).isFalse();
  }

  @Test
  void unknownTypesAreOpenedCountedAndDiscarded() {
    Wire wire = Wire.of(alice(), bob().knows(ALICE.speaker())).run();

    wire.acceptor.send((byte) 0x6B);
    wire.acceptor.send((byte) 0x99);
    wire.acceptor.send(PING);
    wire.pump();

    assertThat(wire.dialer.failure).isNull();
    assertThat(wire.dialer.link.skipped()).isEqualTo(2);
    assertThat(wire.dialer.traffic)
        .containsExactly(
            EstablishedV24.Kind.SKIPPED, EstablishedV24.Kind.SKIPPED, EstablishedV24.Kind.PING);
  }

  @Test
  void aPingWithABodyClosesTheLink() throws GeneralSecurityException {
    Wire wire = Wire.of(alice(), bob()).run();

    wire.dialer.feed(wire.acceptor.link.seal(PING, new byte[1]));

    assertThat(wire.dialer.failure).isEqualTo(HandshakeFailureV24.BODY_NOT_EMPTY);
    assertThat(wire.dialer.link.accepts(PING)).isFalse();
  }

  // --- wrong types ---

  /** A state of one side, named by how many frames it has processed, and what it accepts. */
  private record State(boolean dialer, int processed, Byte... accepted) {}

  @Test
  void everyStateAcceptsExactlyItsTypesAndClosesOnAnyOther() {
    // both sides have to ask for the other bundle, so that every state is passed
    List<State> states =
        List.of(
            new State(false, 0, CLIENT_HELLO),
            new State(false, 1, NEED_BUNDLE, IDENTITY),
            new State(false, 2, IDENTITY),
            new State(false, 3, VERIFY),
            new State(false, 4, FINISHED),
            new State(false, 5, IDENTITY),
            new State(true, 0, SERVER_HELLO, ALERT),
            new State(true, 1, IDENTITY),
            new State(true, 2, VERIFY),
            new State(true, 3, FINISHED),
            new State(true, 4, IDENTITY));
    for (State state : states) {
      List<Byte> accepted = Arrays.asList(state.accepted);
      byte wrong = accepted.contains(FINISHED) ? VERIFY : FINISHED;
      boolean[] stopped = {false};
      Wire wire = Wire.of(alice(), bob());
      wire.tamper =
          (to, index, frame) -> {
            if (to == (state.dialer ? wire.dialer : wire.acceptor) && index == state.processed) {
              for (int type = 0; type < 256; type++) {
                assertThat(to.handshake.accepts((byte) type))
                    .as("%s after %s, type %s", to.name, state.processed, type)
                    .isEqualTo(
                        accepted.contains((byte) type)
                            // the acceptor waiting for the bundle holds traffic
                            || (!state.dialer
                                && state.processed == 5
                                && !FrameTypeV24.isHandshake((byte) type)));
              }
              stopped[0] = true;
              return HandshakeCodecV24.frame(wrong, new byte[32]);
            }
            return frame;
          };

      wire.run();

      End end = state.dialer ? wire.dialer : wire.acceptor;
      assertThat(stopped[0]).isTrue();
      assertThat(end.failure).isEqualTo(HandshakeFailureV24.UNEXPECTED_TYPE);
      assertThat(end.handshake.established()).isEmpty();
    }
  }

  @Test
  void aLightClientMaySendNoIdentity() {
    Wire wire = Wire.light(new Party(SPEAKERS, null, L_H1), bob());
    List<Byte> expected = List.of(NEED_BUNDLE, FINISHED);
    boolean[] checked = {false};
    wire.tamper =
        (to, index, frame) -> {
          if (to == wire.acceptor && index == 1) {
            for (int type = 0; type < 256; type++) {
              assertThat(to.handshake.accepts((byte) type))
                  .isEqualTo(expected.contains((byte) type));
            }
            checked[0] = true;
            return HandshakeCodecV24.frame(IDENTITY, new byte[32]);
          }
          return frame;
        };

    wire.run();

    assertThat(checked[0]).isTrue();
    assertThat(wire.acceptor.failure).isEqualTo(HandshakeFailureV24.UNEXPECTED_TYPE);
  }

  @Test
  void aSideThatFailedStaysDead() {
    Wire wire = Wire.of(alice(), bob());
    wire.dialer.start();
    FrameReaderV24.Frame wrong = new FrameReaderV24.Frame(VERIFY, new byte[0]);

    assertThatThrownBy(() -> wire.acceptor.handshake.receive(wrong))
        .isInstanceOf(HandshakeRejectedV24.class);
    byte[] hello = wire.dialer.outbox.get(0);
    FrameReaderV24.Frame right =
        new FrameReaderV24.Frame(CLIENT_HELLO, Arrays.copyOfRange(hello, 5, hello.length));
    assertThatThrownBy(() -> wire.acceptor.handshake.receive(right))
        .isInstanceOf(HandshakeRejectedV24.class);
    assertThat(wire.acceptor.handshake.failure()).contains(HandshakeFailureV24.UNEXPECTED_TYPE);
  }

  @Test
  void anAbortedHandshakeAcceptsNothing() {
    Wire wire = Wire.of(alice(), bob());
    wire.dialer.start();

    wire.dialer.handshake.abort();

    assertThat(wire.dialer.handshake.accepts(SERVER_HELLO)).isFalse();
    assertThat(wire.dialer.handshake.failure()).isEmpty();
  }

  // --- tampering ---

  /** The positions of a frame: header type, length, and begin, middle and end of the body. */
  private static List<Integer> regions(byte[] frame) {
    List<Integer> regions = new ArrayList<>(List.of(0, 1, 4));
    if (frame.length > 5) {
      regions.addAll(
          List.of(5, 5 + (frame.length - 5) / 3, 5 + (frame.length - 5) * 2 / 3, frame.length - 1));
    }
    return regions;
  }

  @Test
  void aFlippedByteAnywhereInAnyFrameEndsTheHandshake() {
    // frames per direction with NeedBundle both ways
    int[] frames = {6, 6};
    int runs = 0;
    for (int direction = 0; direction < 2; direction++) {
      boolean towardsDialer = direction == 0;
      for (int index = 0; index < frames[direction]; index++) {
        for (int region = 0; region < 7; region++) {
          int target = index;
          int at = region;
          boolean[] flipped = {false};
          Wire wire = Wire.of(alice(), bob());
          wire.tamper =
              (to, i, frame) -> {
                if (to != (towardsDialer ? wire.dialer : wire.acceptor) || i != target) {
                  return frame;
                }
                List<Integer> regions = regions(frame);
                if (at >= regions.size()) {
                  return frame;
                }
                flipped[0] = true;
                byte[] changed = frame.clone();
                changed[regions.get(at)] ^= 1;
                return changed;
              };
          wire.run();
          if (!flipped[0]) {
            continue;
          }
          runs++;
          End receiver = towardsDialer ? wire.dialer : wire.acceptor;
          End other = towardsDialer ? wire.acceptor : wire.dialer;
          assertThat(receiver.link == null || other.link == null || receiver.failure != null)
              .as("frame %s towards %s, region %s", target, receiver.name, at)
              .isTrue();
        }
      }
    }
    assertThat(runs).isGreaterThan(60);
  }

  private static byte[] rewrite(byte[] frame, UnaryOperator<byte[]> body) {
    return HandshakeCodecV24.frame(
        frame[0], body.apply(Arrays.copyOfRange(frame, 5, frame.length)));
  }

  private static ClientHello.Builder clientHello(byte[] body) {
    try {
      return ClientHello.parseFrom(body).toBuilder();
    } catch (com.google.protobuf.InvalidProtocolBufferException e) {
      throw new IllegalStateException(e);
    }
  }

  private static ServerHello.Builder serverHello(byte[] body) {
    try {
      return ServerHello.parseFrom(body).toBuilder();
    } catch (com.google.protobuf.InvalidProtocolBufferException e) {
      throw new IllegalStateException(e);
    }
  }

  private static Wire withChangedHello(boolean toDialer, UnaryOperator<byte[]> change) {
    Wire wire = Wire.of(alice(L_H1, L_H2), bob(L_H1, L_H2));
    wire.tamper =
        (to, index, frame) ->
            index == 0 && to == (toDialer ? wire.dialer : wire.acceptor)
                ? rewrite(frame, change)
                : frame;
    return wire.run();
  }

  @Test
  void anOfferOrASelectionChangedInTransitIsNoticed() {
    Wire shortened =
        withChangedHello(
            false, body -> clientHello(body).clearSuites().addSuites(0x0111).build().toByteArray());
    Wire listChanged =
        withChangedHello(
            true, body -> serverHello(body).clearSuites().addSuites(0x0111).build().toByteArray());
    Wire selected =
        withChangedHello(
            true, body -> serverHello(body).setSelectedSuite(0x0112).build().toByteArray());

    for (Wire wire : List.of(shortened, listChanged)) {
      assertThat(wire.dialer.failure).isEqualTo(HandshakeFailureV24.RECORD_FAILED);
      assertThat(wire.acceptor.link).isNull();
    }
    assertThat(selected.dialer.failure).isEqualTo(HandshakeFailureV24.BAD_SELECTED_SUITE);
  }

  @Test
  void aKeyShareOfAnotherFormEndsBeforeAnyKeyOperation() {
    Party acceptor = bob();
    Wire wire = Wire.of(alice(), acceptor);
    wire.tamper =
        (to, index, frame) ->
            to == wire.acceptor
                ? rewrite(
                    frame,
                    body ->
                        clientHello(body)
                            .setKemPublic(ByteString.copyFrom(new byte[7]))
                            .build()
                            .toByteArray())
                : frame;

    wire.run();

    assertThat(wire.acceptor.failure).isEqualTo(HandshakeFailureV24.KEM_WRONG_LENGTH);
    assertThat(acceptor.kem.encapsulated).isZero();
  }

  @Test
  void aMalformedAndADegenerateKeyShareAreToldApart() {
    int length = Handshakes.REGISTRY.link(L_H1).orElseThrow().kem().publicKeyLength();
    byte[] malformed = new byte[length];
    Arrays.fill(malformed, (byte) 0xFF);

    Wire first = withKemPublic(malformed);
    // a valid ML-KEM half with the all-zero X25519 point behind it
    Wire second = withKemPublic(null);

    assertThat(first.acceptor.failure).isEqualTo(HandshakeFailureV24.KEM_INVALID_KEY);
    assertThat(second.acceptor.failure).isEqualTo(HandshakeFailureV24.KEM_DEGENERATE_KEY);
  }

  private static Wire withKemPublic(byte[] replacement) {
    Wire wire = Wire.of(alice(), bob());
    wire.tamper =
        (to, index, frame) ->
            to == wire.acceptor
                ? rewrite(
                    frame,
                    body -> {
                      byte[] key = replacement;
                      if (key == null) {
                        key = clientHello(body).getKemPublic().toByteArray();
                        Arrays.fill(key, key.length - 32, key.length, (byte) 0);
                      }
                      return clientHello(body)
                          .setKemPublic(ByteString.copyFrom(key))
                          .build()
                          .toByteArray();
                    })
                : frame;
    return wire.run();
  }

  @Test
  void aReflectedFrameDoesNotOpen() {
    Wire wire = Wire.of(alice(), bob());
    wire.dialer.start();
    wire.acceptor.feed(wire.dialer.outbox.remove(0));
    // the acceptor's own Identity comes back to it
    byte[] ownIdentity = wire.acceptor.outbox.get(1);

    wire.acceptor.feed(ownIdentity);

    assertThat(wire.acceptor.failure).isEqualTo(HandshakeFailureV24.RECORD_FAILED);

    Wire hello = Wire.of(alice(), bob());
    hello.dialer.start();
    hello.dialer.feed(hello.dialer.outbox.get(0));
    assertThat(hello.dialer.failure).isEqualTo(HandshakeFailureV24.UNEXPECTED_TYPE);
  }

  @Test
  void twoSidesOfTheSameRoleGetNowhere() {
    Party first = alice();
    Party second = bob();
    Wire dialers =
        new Wire(
            HandshakeV24.dialer(first.environment(), first.speaker, 1),
            HandshakeV24.dialer(second.environment(), second.speaker, 2));
    Wire acceptors =
        new Wire(
            HandshakeV24.acceptor(first.environment(), first.speaker),
            HandshakeV24.acceptor(second.environment(), second.speaker));

    dialers.dialer.start();
    dialers.acceptor.start();
    byte[] firstHello = dialers.dialer.outbox.get(0);
    byte[] secondHello = dialers.acceptor.outbox.get(0);
    dialers.acceptor.feed(firstHello);
    dialers.dialer.feed(secondHello);
    acceptors.run();

    assertThat(dialers.dialer.failure).isEqualTo(HandshakeFailureV24.UNEXPECTED_TYPE);
    assertThat(dialers.acceptor.failure).isEqualTo(HandshakeFailureV24.UNEXPECTED_TYPE);
    assertThat(acceptors.dialer.received).isEmpty();
    assertThat(acceptors.acceptor.received).isEmpty();
  }

  // --- signatures ---

  @Test
  void aTranscriptSignatureMustBeThatOfEveryOwnKeyOverThisTranscript() {
    List<Consumer<Party>> wrongSigners =
        List.of(
            party -> party.speaker = SPEAKERS.withOneSignature(party.speaker, 0),
            party -> party.speaker = SPEAKERS.withOneSignature(party.speaker, 1),
            party ->
                party.speaker =
                    SPEAKERS.withForeignKeys(
                        party.speaker, party.speaker == ALICE.speaker() ? BOB : ALICE),
            party ->
                party.speaker =
                    SPEAKERS.signingAnotherMessage(party.speaker == ALICE.speaker() ? ALICE : BOB));
    for (Consumer<Party> wrong : wrongSigners) {
      Party acceptor = bob();
      Party dialer = alice().knows(acceptor.speaker);
      wrong.accept(acceptor);
      Wire node = Wire.of(dialer, acceptor).run();
      assertThat(node.dialer.failure).isEqualTo(HandshakeFailureV24.SIGNATURE_INVALID);
      assertThat(node.acceptor.link).isNull();

      Party dialing = alice();
      Party accepting = bob().knows(dialing.speaker);
      wrong.accept(dialing);
      Wire client = Wire.of(dialing, accepting).run();
      assertThat(client.acceptor.failure).isEqualTo(HandshakeFailureV24.SIGNATURE_INVALID);
      assertThat(client.acceptor.link).isNull();
    }
  }

  // --- refs and bundles ---

  @Test
  void aRefToAnOlderBundleEndsTheHandshakeAndToANewerOneAsksForIt() {
    TestSpeakers speakers = new TestSpeakers();
    TestSpeakers.Node dialing = speakers.node();
    TestSpeakers.Node node = speakers.node();
    IdentitySpeaker old = node.speaker();
    speakers.now += 20 * 24 * 60 * 60;
    node.renew();
    dialing.renew();
    IdentitySpeaker renewed = node.speaker();
    assertThat(renewed.seq()).isGreaterThan(old.seq());

    Party knowsNew = new Party(speakers, dialing.speaker(), L_H1).knows(renewed);
    Wire outdated = Wire.of(knowsNew, new Party(speakers, old, L_H1)).run();
    Party knowsOld = new Party(speakers, dialing.speaker(), L_H1).knows(old);
    Wire newer = Wire.of(knowsOld, new Party(speakers, renewed, L_H1)).run();

    assertThat(outdated.dialer.failure).isEqualTo(HandshakeFailureV24.REF_OUTDATED);
    assertThat(newer.dialer.failure).isNull();
    assertThat(needBundles(newer.acceptor)).isOne();
    assertThat(newer.dialer.link.peer()).contains(renewed.fingerprint());
  }

  @Test
  void aDeliveredBundleThatIsNotTheOneOfTheRefIsRefusedBeforeItsSignatures() {
    Party acceptor = bob();
    acceptor.speaker = SPEAKERS.deliveringAnotherBundle(BOB.speaker(), ALICE.speaker());
    Party dialer = alice();
    SPEAKERS.counting.verified.clear();

    Wire wire = Wire.of(dialer, acceptor).run();

    assertThat(wire.dialer.failure).isEqualTo(HandshakeFailureV24.BUNDLE_MISMATCH);
    assertThat(SPEAKERS.counting.verified).isEmpty();
    assertThat(dialer.bundles.find(ALICE.speaker().fingerprint())).isEmpty();
  }

  @Test
  void anExpiredBundleIsRefusedCachedOrDelivered() {
    TestSpeakers speakers = new TestSpeakers();
    IdentitySpeaker dialing = speakers.node().speaker();
    IdentitySpeaker node = speakers.node().speaker();
    Party cached = new Party(speakers, dialing, L_H1).knows(node);
    speakers.now = node.bundle().content().notAfter() - 1;
    Party fresh = new Party(speakers, dialing, L_H1);

    // the bundle expires between the ref and the end of the handshake, or before the ref
    Wire late = Wire.of(cached, new Party(speakers, node, L_H1));
    late.tamper = expiringAt(late, speakers, node, 3);
    late.run();
    speakers.now = node.bundle().content().notAfter();
    Wire cachedAndExpired = Wire.of(cached, new Party(speakers, node, L_H1)).run();
    Wire delivered = Wire.of(fresh, new Party(speakers, node, L_H1)).run();

    assertThat(late.dialer.failure).isEqualTo(HandshakeFailureV24.BUNDLE_UNACCEPTABLE);
    // the same at the acceptor, which has its own look at the dialer's bundle
    speakers.now = TestSpeakers.START;
    Party acceptor = new Party(speakers, node, L_H1).knows(dialing);
    Wire acceptorLate = Wire.of(new Party(speakers, dialing, L_H1).knows(node), acceptor);
    acceptorLate.tamper =
        (to, index, bytes) -> {
          if (to == acceptorLate.acceptor && index == 3) {
            speakers.now = dialing.bundle().content().notAfter();
          }
          return bytes;
        };
    acceptorLate.run();
    assertThat(acceptorLate.acceptor.failure).isEqualTo(HandshakeFailureV24.BUNDLE_UNACCEPTABLE);
    assertThat(cachedAndExpired.dialer.failure).isEqualTo(HandshakeFailureV24.BUNDLE_UNACCEPTABLE);
    assertThat(delivered.dialer.failure).isEqualTo(HandshakeFailureV24.BUNDLE_UNACCEPTABLE);
  }

  private static Handshakes.Tamper expiringAt(
      Wire wire, TestSpeakers speakers, IdentitySpeaker node, int frame) {
    return (to, index, bytes) -> {
      if (to == wire.dialer && index == frame) {
        speakers.now = node.bundle().content().notAfter();
      }
      return bytes;
    };
  }

  /** A {@code Verify} with this many entries, ascending, with empty signatures. */
  private static byte[] verifyWithEntries(int count) {
    var block = im.redpanda.crypto.proto.SignatureBlock.newBuilder();
    for (int id = 1; id <= count; id++) {
      block.addSigs(im.redpanda.crypto.proto.Signature.newBuilder().setAlgId(id));
    }
    return im.redpanda.crypto.proto.Verify.newBuilder()
        .setTranscriptSig(block)
        .build()
        .toByteArray();
  }

  @Test
  void aVerifyWithMoreEntriesThanABundleHasKeysIsRefusedAsItArrives() {
    int most = SPEAKERS.counting.registry.bundleLimits().maxSigKeys();
    for (boolean knows : new boolean[] {false, true}) {
      for (int count : new int[] {most, most + 1}) {
        Party dialer = alice();
        if (knows) {
          dialer.knows(BOB.speaker());
        }
        Party acceptor = bob().knows(ALICE.speaker());
        Wire wire = Wire.of(dialer, acceptor);
        KeyedWire keyed = new KeyedWire(wire, acceptor);
        wire.tamper =
            (to, index, frame) -> {
              keyed.saw(to, frame);
              if (to == wire.dialer && frame[0] == VERIFY) {
                SPEAKERS.counting.verified.clear();
                return keyed.rewrite(to, frame, body -> verifyWithEntries(count));
              }
              return frame;
            };

        wire.run();

        // at the limit the block is kept, and the handshake goes on to the MAC
        assertThat(wire.dialer.failure)
            .isEqualTo(
                count > most
                    ? HandshakeFailureV24.BAD_SIGNATURE_BLOCK
                    : HandshakeFailureV24.MAC_MISMATCH);
        assertThat(wire.dialer.received).hasSize(count > most ? 3 : 4);
        assertThat(SPEAKERS.counting.verified).isEmpty();
      }
    }
  }

  @Test
  void aDeliveredBundleForOtherAlgorithmsThanTheSignatureCostsNoSignatureCheck() {
    for (boolean dialerSide : new boolean[] {true, false}) {
      Party dialer = alice();
      Party acceptor = bob();
      Party signing = dialerSide ? acceptor : dialer;
      Party receiving = dialerSide ? dialer : acceptor;
      // the signing side knows the other one, so that only its own bundle is delivered
      signing.knows(receiving.speaker);
      var peer = signing.speaker.fingerprint();
      signing.speaker = SPEAKERS.withOneSignature(signing.speaker, 0);
      Wire wire = Wire.of(dialer, acceptor);
      wire.tamper =
          (to, index, frame) -> {
            if (to == (dialerSide ? wire.dialer : wire.acceptor) && frame[0] == VERIFY) {
              SPEAKERS.counting.verified.clear();
            }
            return frame;
          };

      wire.run();

      End end = dialerSide ? wire.dialer : wire.acceptor;
      assertThat(end.failure).isEqualTo(HandshakeFailureV24.SIGNATURE_INVALID);
      assertThat(needBundles(dialerSide ? wire.acceptor : wire.dialer)).isOne();
      assertThat(SPEAKERS.counting.verified).isEmpty();
      assertThat(receiving.bundles.find(peer)).isEmpty();
    }
  }

  // --- policy ---

  @Test
  void theSuiteIsJudgedAgainByThePolicyInForceAtTheEnd() {
    for (boolean dialerSide : new boolean[] {true, false}) {
      Party dialer = alice();
      Party acceptor = bob().knows(dialer.speaker);
      Party changing = dialerSide ? dialer : acceptor;
      Wire wire = Wire.of(dialer, acceptor);
      wire.tamper =
          (to, index, frame) -> {
            if (to != wire.acceptor) {
              changing.policy = Handshakes.view(List.of(L_H2));
            }
            return frame;
          };

      wire.run();

      End end = dialerSide ? wire.dialer : wire.acceptor;
      assertThat(end.failure).isEqualTo(HandshakeFailureV24.SUITE_NOT_ACCEPTED);
      assertThat(end.link).isNull();
    }
  }

  @Test
  void theSignatureSetIsJudgedAgainByThePolicyInForceAtTheEnd() {
    for (boolean dialerSide : new boolean[] {true, false}) {
      Party dialer = alice().knows(BOB.speaker());
      Party acceptor = bob().knows(ALICE.speaker());
      Party changing = dialerSide ? dialer : acceptor;
      Wire wire = Wire.of(dialer, acceptor);
      // the Finished of the other side, after its ref was resolved
      wire.tamper =
          (to, index, frame) -> {
            if (to == (dialerSide ? wire.dialer : wire.acceptor) && index == 3) {
              changing.acceptsSigSet = false;
            }
            return frame;
          };

      wire.run();

      End end = dialerSide ? wire.dialer : wire.acceptor;
      assertThat(end.failure).isEqualTo(HandshakeFailureV24.BUNDLE_UNACCEPTABLE);
      assertThat(end.link).isNull();
    }
  }

  @Test
  void aBundleSupersededDuringTheHandshakeEndsIt() {
    TestSpeakers speakers = new TestSpeakers();
    TestSpeakers.Node first = speakers.node();
    TestSpeakers.Node second = speakers.node();
    IdentitySpeaker oldFirst = first.speaker();
    IdentitySpeaker oldSecond = second.speaker();
    speakers.now += 20 * 24 * 60 * 60;
    first.renew();
    second.renew();
    for (boolean dialerSide : new boolean[] {true, false}) {
      Party dialer = new Party(speakers, oldFirst, L_H1).knows(oldSecond);
      Party acceptor = new Party(speakers, oldSecond, L_H1).knows(oldFirst);
      Wire wire = Wire.of(dialer, acceptor);
      wire.tamper =
          (to, index, frame) -> {
            // another connection brings the newer bundle of the peer
            if (to == (dialerSide ? wire.dialer : wire.acceptor) && index == 3) {
              if (dialerSide) {
                dialer.knows(second.speaker());
              } else {
                acceptor.knows(first.speaker());
              }
            }
            return frame;
          };

      wire.run();

      End end = dialerSide ? wire.dialer : wire.acceptor;
      assertThat(end.failure).isEqualTo(HandshakeFailureV24.REF_OUTDATED);
      assertThat(end.link).isNull();
    }
  }

  @Test
  void aBundleEvictedDuringTheHandshakeDoesNotEndIt() {
    for (boolean dialerSide : new boolean[] {true, false}) {
      Party dialer = alice().knows(BOB.speaker());
      Party acceptor = bob().knows(ALICE.speaker());
      Party evicting = dialerSide ? dialer : acceptor;
      var peer = (dialerSide ? BOB : ALICE).speaker().fingerprint();
      Wire wire = Wire.of(dialer, acceptor);
      wire.tamper =
          (to, index, frame) -> {
            // the Finished of the other side, after its ref was resolved
            if (to == (dialerSide ? wire.dialer : wire.acceptor) && index == 3) {
              TestSpeakers.evict(evicting.bundles, peer);
              assertThat(evicting.bundles.find(peer)).isEmpty();
            }
            return frame;
          };

      wire.run();

      assertThat(wire.dialer.failure).isNull();
      assertThat(wire.acceptor.failure).isNull();
      assertThat(wire.dialer.link).isNotNull();
      assertThat(wire.acceptor.link).isNotNull();
    }
  }

  @Test
  void withoutACommonSuiteNothingIsComputed() {
    Party acceptor = bob(L_H2);
    SPEAKERS.counting.signedOperational.clear();
    SPEAKERS.counting.verified.clear();
    Wire wire = Wire.of(alice(L_H1), acceptor);
    wire.tamper =
        (to, index, frame) -> {
          // the policies of these sides have no signed bytes: stop at the Alert
          return to == wire.dialer ? new byte[0] : frame;
        };
    wire.run();
    Wire nothingToOffer = Wire.of(new Party(SPEAKERS, ALICE.speaker()), bob()).run();

    assertThat(wire.acceptor.handshake.accepts(CLIENT_HELLO)).isFalse();
    assertThat(acceptor.kem.encapsulated).isZero();
    assertThat(SPEAKERS.counting.signedOperational).isEmpty();
    assertThat(SPEAKERS.counting.verified).isEmpty();
    assertThat(nothingToOffer.dialer.failure).isEqualTo(HandshakeFailureV24.NO_COMMON_SUITE);
  }

  // --- NeedBundle ---

  @Test
  void aSecondNeedBundleClosesTheDialerAndTheAcceptor() {
    Wire wire = Wire.of(alice(), bob()).run();

    wire.dialer.feed(only(wire.dialer.received, NEED_BUNDLE));

    assertThat(wire.dialer.failure).isEqualTo(HandshakeFailureV24.UNEXPECTED_TYPE);

    Wire during = Wire.of(alice(), bob());
    byte[][] first = new byte[1][];
    during.tamper =
        (to, index, frame) -> {
          if (to == during.acceptor && frame[0] == NEED_BUNDLE) {
            first[0] = frame;
          }
          // the dialer's Identity is replaced by its own NeedBundle
          return to == during.acceptor && index == 2 ? first[0] : frame;
        };
    during.run();
    assertThat(during.acceptor.failure).isEqualTo(HandshakeFailureV24.UNEXPECTED_TYPE);
  }

  @Test
  void aNeedBundleWithABodyClosesInTheHandshakeAndAfterIt() {
    for (boolean toDialer : new boolean[] {true, false}) {
      Party dialer = alice();
      Party acceptor = bob();
      Wire wire = Wire.of(dialer, acceptor);
      KeyedWire keyed = new KeyedWire(wire, acceptor);
      wire.tamper =
          (to, index, frame) -> {
            keyed.saw(to, frame);
            return to == (toDialer ? wire.dialer : wire.acceptor) && frame[0] == NEED_BUNDLE
                ? keyed.rewrite(to, frame, body -> new byte[1])
                : frame;
          };

      wire.run();

      End end = toDialer ? wire.dialer : wire.acceptor;
      assertThat(end.failure).isEqualTo(HandshakeFailureV24.BODY_NOT_EMPTY);
    }
  }

  @Test
  void theLinkItselfRefusesATypeThatMayNotCome() {
    Wire wire = Wire.of(alice(), bob()).run();

    assertThatThrownBy(
            () -> wire.acceptor.link.receive(new FrameReaderV24.Frame(FINISHED, new byte[48])))
        .isInstanceOfSatisfying(
            HandshakeRejectedV24.class,
            e -> assertThat(e.failure()).isEqualTo(HandshakeFailureV24.UNEXPECTED_TYPE));
  }

  @Test
  void theDialerAnswersNoNeedBundleAfterTheFirstTrafficFrame() {
    Wire wire = Wire.of(alice(), bob().knows(ALICE.speaker())).run();
    assertThat(wire.dialer.link.accepts(NEED_BUNDLE)).isTrue();

    wire.acceptor.send(PONG);
    wire.pump();

    assertThat(wire.dialer.link.accepts(NEED_BUNDLE)).isFalse();
  }

  @Test
  void afterTheHandshakeEveryOtherHandshakeTypeCloses() {
    Wire wire = Wire.of(alice(), bob().knows(ALICE.speaker())).run();

    for (int type = 0; type < 256; type++) {
      boolean traffic = !FrameTypeV24.isHandshake((byte) type);
      assertThat(wire.acceptor.link.accepts((byte) type)).as("type %s", type).isEqualTo(traffic);
      assertThat(wire.dialer.link.accepts((byte) type))
          .as("type %s", type)
          .isEqualTo(traffic || type == NEED_BUNDLE);
    }
  }

  @Test
  void aReplayedFrameDoesNotOpenAndAClosedLinkDoesNothing() {
    Wire wire = Wire.of(alice(), bob()).run();
    wire.acceptor.send(PING);
    wire.pump();
    byte[] ping = only(wire.dialer.received, PING);

    wire.dialer.feed(ping);

    assertThat(wire.dialer.failure).isEqualTo(HandshakeFailureV24.RECORD_FAILED);
    assertThat(wire.dialer.link.maySend()).isFalse();
    assertThat(wire.dialer.link.accepts(PING)).isFalse();
    wire.acceptor.link.close();
    assertThatThrownBy(() -> wire.acceptor.link.seal(PING, new byte[0]))
        .isInstanceOf(IllegalStateException.class);
  }

  @Test
  void anUncheckedExceptionWhileSealingClosesTheLink() {
    Wire wire = Wire.of(alice(), bob()).run();

    assertThatThrownBy(() -> wire.acceptor.link.seal(PING, null))
        .isInstanceOf(NullPointerException.class);

    assertThat(wire.acceptor.link.maySend()).isFalse();
    assertThat(wire.acceptor.link.accepts(PONG)).isFalse();
  }

  @Test
  void theDialerAnswersWithTheBundleOfItsRefAfterARenewal() {
    TestSpeakers speakers = new TestSpeakers();
    TestSpeakers.Node dialing = speakers.node();
    IdentitySpeaker node = speakers.node().speaker();
    Party dialer = new Party(speakers, dialing.speaker(), L_H1);
    Party acceptor = new Party(speakers, node, L_H1);
    Wire wire = Wire.of(dialer, acceptor);
    wire.tamper =
        (to, index, frame) -> {
          if (to == wire.dialer && frame[0] == NEED_BUNDLE) {
            speakers.now += 20 * 24 * 60 * 60;
            dialing.renew();
          }
          return frame;
        };

    wire.run();

    assertThat(wire.acceptor.failure).isNull();
    assertThat(wire.acceptor.link.peer()).contains(dialer.speaker.fingerprint());
  }

  // --- cost ---

  @Test
  void aFirstMessageThatFailsCostsNoKeyOperation() {
    byte[] valid;
    Wire template = Wire.of(alice(), bob());
    template.dialer.start();
    valid = template.dialer.outbox.get(0);
    byte[] body = Arrays.copyOfRange(valid, 5, valid.length);
    List<byte[]> bad =
        List.of(
            HandshakeCodecV24.frame(VERIFY, body),
            HandshakeCodecV24.frame((byte) 'k', body),
            HandshakeCodecV24.frame(CLIENT_HELLO, new byte[5000]),
            HandshakeCodecV24.frame(CLIENT_HELLO, new byte[] {-1, -1}),
            HandshakeCodecV24.frame(CLIENT_HELLO, new byte[0]),
            rewrite(valid, b -> clientHello(b).setClientType(2).build().toByteArray()),
            rewrite(valid, b -> clientHello(b).setNonce(ByteString.EMPTY).build().toByteArray()),
            rewrite(valid, b -> clientHello(b).addSuites(0x0111).build().toByteArray()),
            rewrite(valid, b -> clientHello(b).setShareSuite(0x0112).build().toByteArray()),
            rewrite(valid, b -> clientHello(b).setPolicyEpoch(0).build().toByteArray()),
            rewrite(valid, b -> clientHello(b).setListenPort(70000).build().toByteArray()),
            rewrite(
                valid, b -> clientHello(b).setKemPublic(ByteString.EMPTY).build().toByteArray()));
    for (byte[] frame : bad) {
      Party acceptor = bob();
      Wire wire = Wire.of(alice(), acceptor);
      SPEAKERS.counting.signedOperational.clear();
      SPEAKERS.counting.verified.clear();

      wire.acceptor.feed(frame);

      assertThat(wire.acceptor.failure).isNotNull();
      assertThat(acceptor.kem.encapsulated).isZero();
      assertThat(SPEAKERS.counting.signedOperational).isEmpty();
      assertThat(SPEAKERS.counting.verified).isEmpty();
    }
  }

  private static long needBundles(End receiver) {
    return receiver.received.stream().filter(frame -> frame[0] == NEED_BUNDLE).count();
  }

  private static byte[] only(List<byte[]> frames, byte type) {
    return frames.stream().filter(frame -> frame[0] == type).findFirst().orElseThrow();
  }

  private static void trafficFlows(Wire wire) {
    int before = wire.acceptor.traffic.size();
    wire.acceptor.send(PING);
    wire.pump();
    wire.dialer.send(PONG);
    wire.pump();
    assertThat(wire.dialer.failure).isNull();
    assertThat(wire.acceptor.failure).isNull();
    assertThat(wire.dialer.traffic).last().isEqualTo(EstablishedV24.Kind.PING);
    assertThat(wire.acceptor.traffic)
        .hasSize(before + 1)
        .last()
        .isEqualTo(EstablishedV24.Kind.PONG);
  }
}
