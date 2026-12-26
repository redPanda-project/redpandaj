package im.redpanda.transport.v24;

import static im.redpanda.transport.v24.FrameTypeV24.FINISHED;
import static im.redpanda.transport.v24.FrameTypeV24.PING;
import static im.redpanda.transport.v24.FrameTypeV24.PONG;
import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.crypto.SuiteId;
import im.redpanda.crypto.identity.TestSpeakers;
import im.redpanda.transport.v24.Handshakes.Party;
import im.redpanda.transport.v24.Handshakes.Wire;
import java.io.ByteArrayOutputStream;
import java.security.GeneralSecurityException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;

/** Traffic of a dialer that a node holds while it waits for the dialer's bundle. */
class EarlyFramesV24Test {

  private static final SuiteId L_H1 = SuiteId.of(0x0111);
  private static final byte UNKNOWN = (byte) 0x99;

  private static final TestSpeakers SPEAKERS = new TestSpeakers();
  private static final TestSpeakers.Node ALICE = SPEAKERS.node();
  private static final TestSpeakers.Node BOB = SPEAKERS.node();

  private static Wire wire(Party dialer) {
    return Wire.of(dialer, new Party(SPEAKERS, BOB.speaker(), L_H1));
  }

  private static Party alice() {
    return new Party(SPEAKERS, ALICE.speaker(), L_H1);
  }

  /** Puts traffic frames of the dialer right behind its Finished, the third frame of its flight. */
  private static void sendEarly(Wire wire, Runnable afterwards, byte... types) {
    wire.tamper =
        (to, index, frame) -> {
          if (to != wire.acceptor || frame[0] != FINISHED) {
            return frame;
          }
          ByteArrayOutputStream all = new ByteArrayOutputStream();
          all.writeBytes(frame);
          for (byte type : types) {
            try {
              all.writeBytes(wire.dialer.link.seal(type, new byte[type == UNKNOWN ? 1000 : 0]));
            } catch (GeneralSecurityException e) {
              throw new IllegalStateException(e);
            }
          }
          afterwards.run();
          return all.toByteArray();
        };
  }

  @Test
  void heldFramesAreOpenedInOrderOnceTheDialerHasVerified() {
    Wire wire = wire(alice());
    sendEarly(wire, () -> assertThat(wire.acceptor.traffic).isEmpty(), PING, UNKNOWN, PONG);

    wire.run();

    assertThat(wire.acceptor.failure).isNull();
    assertThat(wire.acceptor.traffic)
        .containsExactly(
            EstablishedV24.Kind.PING, EstablishedV24.Kind.SKIPPED, EstablishedV24.Kind.PONG);
    assertThat(wire.acceptor.link.nextEarly()).isEmpty();
    wire.dialer.send(PING);
    wire.pump();
    assertThat(wire.acceptor.failure).isNull();
    assertThat(wire.acceptor.traffic).hasSize(4);
  }

  @Test
  void aWrongVerifyDropsTheHeldFramesUnopened() {
    Party dialer = alice();
    dialer.speaker = SPEAKERS.signingAnotherMessage(ALICE);
    Wire wire = wire(dialer);
    sendEarly(wire, () -> {}, PING, UNKNOWN);

    wire.run();

    assertThat(wire.acceptor.failure).isEqualTo(HandshakeFailureV24.SIGNATURE_INVALID);
    assertThat(wire.acceptor.link).isNull();
    assertThat(wire.acceptor.traffic).isEmpty();
    assertThat(held(wire.acceptor.handshake).capacity()).isZero();
  }

  @Test
  void anAbortedHandshakeReleasesTheBuffer() {
    Wire wire = wire(alice());
    sendEarly(wire, () -> {}, PING);
    Handshakes.Tamper early = wire.tamper;
    // the bundle never arrives
    wire.tamper =
        (to, index, frame) ->
            to == wire.acceptor && index == 5 ? new byte[0] : early.apply(to, index, frame);
    wire.run();
    EarlyFramesV24 held = held(wire.acceptor.handshake);
    assertThat(held.capacity()).isEqualTo(21);

    wire.acceptor.handshake.abort();

    assertThat(held.capacity()).isZero();
  }

  /** Without the room of the reader the handshake itself keeps to the limit. */
  @Test
  void aFrameBeyondTheLimitFailsTheHandshakeThatReceivesIt() {
    Wire wire = wire(alice());
    Handshakes.Tamper nothing = wire.tamper;
    wire.tamper =
        (to, index, frame) ->
            to == wire.acceptor && index == 5 ? new byte[0] : nothing.apply(to, index, frame);
    wire.run();

    wire.acceptor.feed(HandshakeCodecV24.frame(UNKNOWN, new byte[65531]));
    assertThat(wire.acceptor.failure).isNull();
    wire.acceptor.feed(HandshakeCodecV24.frame(PONG, new byte[16]));

    assertThat(wire.acceptor.failure).isEqualTo(HandshakeFailureV24.EARLY_FRAMES_TOO_LONG);
  }

  @Test
  void closingAnEstablishedSideReleasesTheBuffer() {
    Wire wire = wire(alice());
    wire.run();
    EarlyFramesV24 held = held(wire.acceptor.handshake);
    held.add(new FrameReaderV24.Frame(PING, new byte[16]));
    assertThat(held.capacity()).isEqualTo(21);

    wire.acceptor.link.close();

    assertThat(held.capacity()).isZero();
  }

  @Test
  void theBufferGrowsWithWhatArrivesUpToTheLimit() {
    EarlyFramesV24 frames = new EarlyFramesV24();
    assertThat(frames.capacity()).isZero();
    List<FrameReaderV24.Frame> added = new ArrayList<>();
    // 21 + 40_005 + 25_505 + 5 = 65_536
    for (int length : new int[] {16, 40_000, 25_500, 0}) {
      byte[] body = new byte[length];
      if (length > 0) {
        body[length - 1] = (byte) added.size();
      }
      FrameReaderV24.Frame frame = new FrameReaderV24.Frame(UNKNOWN, body);
      assertThat(frames.holds(length)).isTrue();
      frames.add(frame);
      added.add(frame);
      assertThat(frames.capacity()).isLessThanOrEqualTo(65536);
    }
    assertThat(frames.holds(0)).isFalse();

    for (FrameReaderV24.Frame frame : added) {
      FrameReaderV24.Frame next = frames.poll().orElseThrow();
      assertThat(next.type()).isEqualTo(frame.type());
      assertThat(next.body()).isEqualTo(frame.body());
    }
    assertThat(frames.capacity()).isZero();
    assertThat(frames.poll()).isEqualTo(Optional.empty());
    assertThat(frames.holds(65531)).isTrue();
    assertThat(frames.holds(65532)).isFalse();

    frames.add(added.get(0));
    assertThat(frames.capacity()).isEqualTo(21);
  }

  private static EarlyFramesV24 held(HandshakeV24 handshake) {
    try {
      var field = HandshakeV24.class.getDeclaredField("earlyFrames");
      field.setAccessible(true);
      return (EarlyFramesV24) field.get(handshake);
    } catch (ReflectiveOperationException e) {
      throw new IllegalStateException(e);
    }
  }
}
