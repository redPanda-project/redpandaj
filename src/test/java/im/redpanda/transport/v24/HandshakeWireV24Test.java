package im.redpanda.transport.v24;

import static im.redpanda.transport.v24.FrameTypeV24.CLIENT_HELLO;
import static im.redpanda.transport.v24.FrameTypeV24.FINISHED;
import static im.redpanda.transport.v24.FrameTypeV24.IDENTITY;
import static im.redpanda.transport.v24.FrameTypeV24.NEED_BUNDLE;
import static im.redpanda.transport.v24.FrameTypeV24.PING;
import static im.redpanda.transport.v24.FrameTypeV24.PONG;
import static im.redpanda.transport.v24.FrameTypeV24.SERVER_HELLO;
import static im.redpanda.transport.v24.FrameTypeV24.VERIFY;
import static im.redpanda.transport.v24.KeyedWire.body;
import static im.redpanda.transport.v24.KeyedWire.parsed;
import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.crypto.Kdf;
import im.redpanda.crypto.SuiteId;
import im.redpanda.crypto.identity.BundleVerifier;
import im.redpanda.crypto.identity.IdentitySpeaker;
import im.redpanda.crypto.identity.TestSpeakers;
import im.redpanda.transport.v24.Handshakes.Party;
import im.redpanda.transport.v24.Handshakes.Wire;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.util.Iterator;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * What is on the wire, checked from outside: with an own key schedule and transcript and with the
 * labels of the specification, not with what the two sides agree on between themselves.
 */
class HandshakeWireV24Test {

  private static final TestSpeakers SPEAKERS = new TestSpeakers();
  private static final TestSpeakers.Node ALICE = SPEAKERS.node();
  private static final TestSpeakers.Node BOB = SPEAKERS.node();

  static Stream<Arguments> suitesAndDialers() {
    return Handshakes.kemSuites().stream()
        .flatMap(suite -> Stream.of(Arguments.of(suite, false), Arguments.of(suite, true)));
  }

  /** Neither side knows the other, so that every frame type passes in both directions. */
  @ParameterizedTest
  @MethodSource("suitesAndDialers")
  void everyFrameOpensAndHoldsWhatThePlanSays(SuiteId id, boolean light)
      throws GeneralSecurityException {
    IdentitySpeaker node = BOB.speaker();
    IdentitySpeaker dialing = ALICE.speaker();
    Party client = new Party(SPEAKERS, light ? null : dialing, id);
    Party acceptor = new Party(SPEAKERS, node, id);
    Wire wire = light ? Wire.light(client, acceptor) : Wire.of(client, acceptor);
    KeyedWire keyed = new KeyedWire(wire, acceptor);
    wire.tamper =
        (to, index, frame) -> {
          keyed.saw(to, frame);
          return frame;
        };
    wire.run();
    wire.acceptor.send(PING);
    wire.pump();
    wire.dialer.send(PONG);
    wire.pump();
    assertThat(wire.dialer.failure).isNull();
    assertThat(wire.acceptor.failure).isNull();

    Iterator<byte[]> fromNode = keyed.toDialer.iterator();
    Iterator<byte[]> fromDialer = keyed.toAcceptor.iterator();
    byte[] clientHello = next(fromDialer, CLIENT_HELLO);
    byte[] serverHello = next(fromNode, SERVER_HELLO);
    Kdf kdf = keyed.suite().suite().kdf();
    TranscriptV24 transcript = new TranscriptV24();
    transcript.append(CLIENT_HELLO, body(clientHello));
    transcript.append(SERVER_HELLO, body(serverHello));
    KeyScheduleV24 schedule = keyed.schedule();

    var offer = HandshakeCodecV24.decodeClientHello(body(clientHello));
    assertThat(offer.lightClient()).isEqualTo(light);
    assertThat(offer.listenPort()).isEqualTo(light ? 0 : 59558);
    assertThat(offer.policyEpoch()).isEqualTo(7);
    assertThat(
            HandshakeCodecV24.decodeServerHello(
                    body(serverHello),
                    offer.suites(),
                    offer.shareSuite(),
                    keyed.suite().suite().kem().ciphertextLength())
                .policyEpoch())
        .isEqualTo(7);

    // the node's flight
    RecordKeyV24 nodeKey = schedule.serverHandshake();
    flight(nodeKey, fromNode, transcript, kdf, node, "rp24 server", schedule, true);

    // the dialer asks for the node's bundle before it shows itself
    RecordKeyV24 dialerKey = schedule.clientHandshake();
    assertThat(dialerKey.open(parsed(next(fromDialer, NEED_BUNDLE)))).isEmpty();
    delivered(nodeKey, fromNode, node);
    if (light) {
      byte[] finished = dialerKey.open(parsed(next(fromDialer, FINISHED)));
      assertThat(HandshakeCodecV24.decodeFinished(finished, kdf.hashLength()))
          .isEqualTo(schedule.clientFinished(transcript.hash(kdf)));
      transcript.append(FINISHED, finished);
    } else {
      flight(dialerKey, fromDialer, transcript, kdf, dialing, "rp24 client", schedule, false);
      assertThat(nodeKey.open(parsed(next(fromNode, NEED_BUNDLE)))).isEmpty();
      delivered(dialerKey, fromDialer, dialing);
    }

    KeyScheduleV24.Traffic traffic = schedule.traffic(transcript.hash(kdf));
    assertThat(traffic.server().open(parsed(next(fromNode, PING)))).isEmpty();
    assertThat(traffic.client().open(parsed(next(fromDialer, PONG)))).isEmpty();
    assertThat(fromNode).isExhausted();
    assertThat(fromDialer).isExhausted();
  }

  private static byte[] next(Iterator<byte[]> frames, byte type) {
    byte[] frame = frames.next();
    assertThat(frame[0]).isEqualTo(type);
    return frame;
  }

  /** {@code Identity} with the ref, {@code Verify} and {@code Finished} of one side. */
  private static void flight(
      RecordKeyV24 key,
      Iterator<byte[]> frames,
      TranscriptV24 transcript,
      Kdf kdf,
      IdentitySpeaker speaker,
      String context,
      KeyScheduleV24 schedule,
      boolean server)
      throws GeneralSecurityException {
    byte[] identity = key.open(parsed(next(frames, IDENTITY)));
    var ref = HandshakeCodecV24.decodeBundleRef(identity);
    assertThat(ref.fingerprint()).isEqualTo(speaker.fingerprint());
    assertThat(ref.seq()).isEqualTo(speaker.seq());
    transcript.append(IDENTITY, identity);

    byte[] verify = key.open(parsed(next(frames, VERIFY)));
    BundleVerifier bundles = SPEAKERS.verifier();
    assertThat(
            bundles.verifySignature(
                speaker.bundle(),
                context.getBytes(StandardCharsets.US_ASCII),
                transcript.hash(kdf),
                HandshakeCodecV24.decodeVerify(verify, bundles.maxSigKeys())))
        .isTrue();
    transcript.append(VERIFY, verify);

    byte[] finished = key.open(parsed(next(frames, FINISHED)));
    byte[] hash = transcript.hash(kdf);
    assertThat(HandshakeCodecV24.decodeFinished(finished, kdf.hashLength()))
        .isEqualTo(server ? schedule.serverFinished(hash) : schedule.clientFinished(hash));
    transcript.append(FINISHED, finished);
  }

  /** The bundle that answers a {@code NeedBundle}; it is no part of the transcript. */
  private static void delivered(RecordKeyV24 key, Iterator<byte[]> frames, IdentitySpeaker speaker)
      throws GeneralSecurityException {
    byte[] identity = key.open(parsed(next(frames, IDENTITY)));
    assertThat(HandshakeCodecV24.decodeBundle(identity)).isEqualTo(speaker.bundle().signedBundle());
  }

  /** Who sends the {@code Finished} with the wrong MAC. */
  static Stream<Arguments> senders() {
    return Stream.of("node", "dialer", "light client").map(Arguments::of);
  }

  /** The frame opens under its record key, so the MAC is what decides. */
  @ParameterizedTest
  @MethodSource("senders")
  void aWrongMacEndsTheHandshakeBeforeAnySignatureIsVerified(String sender) {
    boolean toDialer = sender.equals("node");
    boolean light = sender.equals("light client");
    for (SuiteId id : List.copyOf(Handshakes.kemSuites())) {
      Party client = new Party(SPEAKERS, light ? null : ALICE.speaker(), id).knows(BOB.speaker());
      Party acceptor = new Party(SPEAKERS, BOB.speaker(), id).knows(ALICE.speaker());
      Wire wire = light ? Wire.light(client, acceptor) : Wire.of(client, acceptor);
      KeyedWire keyed = new KeyedWire(wire, acceptor);
      wire.tamper =
          (to, index, frame) -> {
            keyed.saw(to, frame);
            if (to != (toDialer ? wire.dialer : wire.acceptor) || frame[0] != FINISHED) {
              return frame;
            }
            SPEAKERS.counting.verified.clear();
            return keyed.rewrite(
                to,
                frame,
                finished -> {
                  finished[finished.length - 1] ^= 1;
                  return finished;
                });
          };

      wire.run();

      var end = toDialer ? wire.dialer : wire.acceptor;
      assertThat(end.failure).isEqualTo(HandshakeFailureV24.MAC_MISMATCH);
      assertThat(end.link).isNull();
      assertThat(SPEAKERS.counting.verified).isEmpty();
    }
  }
}
