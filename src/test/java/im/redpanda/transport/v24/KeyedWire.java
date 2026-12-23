package im.redpanda.transport.v24;

import im.redpanda.crypto.Encapsulation;
import im.redpanda.crypto.Kem;
import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.policy.NegotiatedSuite;
import im.redpanda.transport.v24.Handshakes.CountingKem;
import im.redpanda.transport.v24.Handshakes.End;
import im.redpanda.transport.v24.Handshakes.Party;
import im.redpanda.transport.v24.Handshakes.Wire;
import java.security.GeneralSecurityException;
import java.security.InvalidKeyException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.UnaryOperator;

/**
 * Reads and rewrites the encrypted handshake frames of a wire. It takes the KEM secret from the
 * acceptor's key agreement and builds its own key schedule and transcript from the bytes on the
 * wire; nothing comes from the state of a side. The tamper of the wire has to show it every frame.
 */
final class KeyedWire {

  private final Wire wire;
  private final Party acceptor;
  final List<byte[]> toDialer = new ArrayList<>();
  final List<byte[]> toAcceptor = new ArrayList<>();
  byte[] secret;

  /** Replaces the acceptor of {@code wire} by one whose KEM secret this object sees. */
  KeyedWire(Wire wire, Party party) {
    this.wire = wire;
    this.acceptor = party;
    CountingKem seeing =
        new CountingKem() {
          @Override
          public Encapsulation encapsulate(Kem kem, PublicKey publicKey)
              throws InvalidKeyException {
            Encapsulation encapsulation = super.encapsulate(kem, publicKey);
            secret = encapsulation.sharedSecret();
            return encapsulation;
          }
        };
    wire.acceptor =
        new End(
            "acceptor",
            HandshakeV24.acceptor(
                new HandshakeV24.Environment(
                    Handshakes.REGISTRY,
                    () -> acceptor.policy,
                    acceptor.bundles,
                    Handshakes::randomNonce,
                    seeing),
                acceptor.speaker));
  }

  void saw(End to, byte[] frame) {
    (to == wire.dialer ? toDialer : toAcceptor).add(frame);
  }

  static byte[] body(byte[] frame) {
    return Arrays.copyOfRange(frame, FrameReaderV24.HEADER_LENGTH, frame.length);
  }

  static FrameReaderV24.Frame parsed(byte[] frame) {
    return new FrameReaderV24.Frame(frame[0], body(frame));
  }

  NegotiatedSuite suite() {
    return Negotiated.of(Handshakes.REGISTRY, acceptor.policy.preferenceOrder(null).get(0));
  }

  /** A new schedule of this handshake; the transcript of the two hellos gives its keys. */
  KeyScheduleV24 schedule() {
    TranscriptV24 transcript = new TranscriptV24();
    transcript.append(FrameTypeV24.CLIENT_HELLO, body(toAcceptor.get(0)));
    transcript.append(FrameTypeV24.SERVER_HELLO, body(toDialer.get(0)));
    return new KeyScheduleV24(suite(), secret, transcript.hash(suite().suite().kdf()));
  }

  /**
   * The frame just seen, with a changed body under the same record key and counter. Only for the
   * frames of the handshake: everything after the hello of its direction is under one key.
   */
  byte[] rewrite(End to, byte[] frame, UnaryOperator<byte[]> change) {
    boolean towardsDialer = to == wire.dialer;
    KeyScheduleV24 schedule = schedule();
    RecordKeyV24 key = towardsDialer ? schedule.serverHandshake() : schedule.clientHandshake();
    // the first frame of each direction is the hello
    long counter = (towardsDialer ? toDialer : toAcceptor).size() - 2L;
    try {
      byte[] plaintext = at(key, counter).open(parsed(frame));
      return at(key, counter).seal(frame[0], change.apply(plaintext));
    } catch (GeneralSecurityException e) {
      throw new IllegalStateException(e);
    }
  }

  private RecordKeyV24 at(RecordKeyV24 key, long counter) {
    return new RecordKeyV24(suite().suite().aead(), key.key(), key.iv(), suite().tag(), counter);
  }
}
