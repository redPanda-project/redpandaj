package im.redpanda.transport.v24;

import im.redpanda.crypto.identity.Fingerprint;
import im.redpanda.crypto.policy.NegotiatedSuite;
import java.security.GeneralSecurityException;
import java.util.List;
import java.util.Optional;

/**
 * One side of a link after its handshake: the traffic keys and who the other side is. A type of
 * {@link CommandV24} that may come from the other side is handed out with its body; every other
 * type that is not a handshake message is opened, counted and discarded.
 *
 * <p>Both sides may send at once. A dialer has authenticated the node then, not the node the
 * dialer: that it has, shows the first traffic frame of the node ({@link #trafficReceived}). The
 * accepting side may have held traffic of the dialer until it could authenticate it: the caller
 * takes those frames with {@link #nextEarly} and gives each to {@link #receive}, before any frame
 * that follows.
 *
 * <p>A dialing node keeps its handshake keys until that first traffic frame, to answer one {@code
 * NeedBundle} with the bundle its ref named. After any failure the instance is dead and has erased
 * its keys. Not thread-safe: the link seals and queues in one step.
 */
public final class EstablishedV24 {

  /** What a received frame was. */
  public enum Kind {
    PING,
    PONG,
    /** The other side asked for the bundle of the own ref; the reply carries it. */
    NEED_BUNDLE,
    /** A command other than the above; type and body are those of the frame. */
    COMMAND,
    /** A type this build does not know, or one that may not come from the other side. */
    SKIPPED
  }

  /**
   * The kind of a received frame and the frames to send in answer, mostly none. A {@link
   * Kind#COMMAND} carries its type and its opened body; for the other kinds the body is empty.
   */
  public record Received(Kind kind, List<byte[]> reply, byte type, byte[] body) {

    public Received {
      reply = List.copyOf(reply);
      body = body.clone();
    }

    private Received(Kind kind, List<byte[]> reply, byte type) {
      this(kind, reply, type, new byte[0]);
    }

    @Override
    public byte[] body() {
      return body.clone();
    }
  }

  private final int tagLength;
  private final String suiteName;
  private final boolean suiteSunset;
  private final Fingerprint peer;
  private final CommandV24.Direction inbound;
  private final RecordKeyV24 send;
  private final RecordKeyV24 receive;

  private final EarlyFramesV24 earlyFrames;

  private RecordKeyV24 handshakeSend;
  private RecordKeyV24 handshakeReceive;
  private byte[] ownBundle;
  private boolean bundleSent;
  private boolean trafficReceived;
  private boolean closed;
  private long skipped;

  EstablishedV24(
      NegotiatedSuite negotiated,
      String suiteName,
      boolean suiteSunset,
      Fingerprint peer,
      CommandV24.Direction inbound,
      RecordKeyV24 send,
      RecordKeyV24 receive,
      RecordKeyV24 handshakeSend,
      RecordKeyV24 handshakeReceive,
      byte[] ownBundle,
      EarlyFramesV24 earlyFrames) {
    this.tagLength = negotiated.suite().aead().tagLength();
    this.suiteName = suiteName;
    this.suiteSunset = suiteSunset;
    this.earlyFrames = earlyFrames;
    this.peer = peer;
    this.inbound = inbound;
    this.send = send;
    this.receive = receive;
    this.handshakeSend = handshakeSend;
    this.handshakeReceive = handshakeReceive;
    this.ownBundle = ownBundle;
  }

  /**
   * The authenticated fingerprint of the other side; empty if it is a light client. That it is the
   * node the dialer wanted is the dialer's question.
   */
  public Optional<Fingerprint> peer() {
    return Optional.ofNullable(peer);
  }

  /** The registry name of the LINK suite of this side. */
  public String suiteName() {
    return suiteName;
  }

  /** Whether the policy in force at the end of the handshake had that suite on its way out. */
  public boolean suiteSunset() {
    return suiteSunset;
  }

  /** Whether this side may send traffic: as long as it is not closed. */
  public boolean maySend() {
    return !closed;
  }

  /**
   * Whether a traffic frame of the other side has been opened; a {@code NeedBundle} is none. For a
   * dialer this is the proof that the node has authenticated it.
   */
  public boolean trafficReceived() {
    return trafficReceived;
  }

  /**
   * The next traffic frame the acceptor has held before it was done, in the order of arrival; empty
   * if there is none (any more).
   */
  public Optional<FrameReaderV24.Frame> nextEarly() {
    return earlyFrames.poll();
  }

  /** The frames opened and discarded because their type is unknown or not to come from there. */
  public long skipped() {
    return skipped;
  }

  /** Whether a frame of this type may come now: the predicate of the frame reader. */
  public boolean accepts(byte type) {
    if (closed) {
      return false;
    }
    if (type == FrameTypeV24.NEED_BUNDLE) {
      return handshakeReceive != null && !bundleSent;
    }
    return !FrameTypeV24.isHandshake(type);
  }

  /** The smallest {@code length} of a frame: the tag. */
  public int minimumLength() {
    return tagLength;
  }

  /**
   * The largest {@code length} of a frame of this type from the other side: the maximum for the
   * frame reader.
   */
  public int maxLength(byte type) {
    return FrameTypeV24.isHandshake(type)
        ? FrameTypeV24.maxLength(type)
        : CommandV24.maxLength(type, inbound);
  }

  /**
   * Opens the next frame.
   *
   * @throws HandshakeRejectedV24 if the connection has to be closed; this side is dead then
   */
  public Received receive(FrameReaderV24.Frame frame) throws HandshakeRejectedV24 {
    boolean processed = false;
    try {
      if (!accepts(frame.type())) {
        throw new HandshakeRejectedV24(HandshakeFailureV24.UNEXPECTED_TYPE);
      }
      Received received =
          frame.type() == FrameTypeV24.NEED_BUNDLE ? needBundle(frame) : traffic(frame);
      processed = true;
      return received;
    } finally {
      if (!processed) {
        close();
      }
    }
  }

  /**
   * Seals one traffic frame.
   *
   * <p>A dialer must not send more than {@code earlyFramesMaxBytes} of the registry, 5-byte headers
   * included, before {@link #trafficReceived}: a node that waits for its bundle holds these frames
   * and closes beyond that. This method does not count them; a link of a node sends one {@code
   * PING} and otherwise only answers frames it has received.
   *
   * @return the whole frame
   * @throws IllegalStateException if this side may not send now
   * @throws GeneralSecurityException if the key can seal nothing more; this side is dead then,
   *     close the connection
   */
  public byte[] seal(byte type, byte[] body) throws GeneralSecurityException {
    if (FrameTypeV24.isHandshake(type)) {
      throw new IllegalArgumentException("a handshake type is no traffic");
    }
    if (!maySend()) {
      throw new IllegalStateException("this side may not send traffic now");
    }
    boolean sealed = false;
    try {
      byte[] frame = send.seal(type, body);
      sealed = true;
      return frame;
    } finally {
      if (!sealed) {
        close();
      }
    }
  }

  /** Erases all keys; nothing is sealed or opened afterwards. */
  public void close() {
    closed = true;
    earlyFrames.clear();
    send.erase();
    receive.erase();
    eraseHandshakeKeys();
  }

  private Received needBundle(FrameReaderV24.Frame frame) throws HandshakeRejectedV24 {
    HandshakeCodecV24.requireEmpty(open(handshakeReceive, frame));
    bundleSent = true;
    try {
      return new Received(
          Kind.NEED_BUNDLE,
          List.of(handshakeSend.seal(FrameTypeV24.IDENTITY, ownBundle)),
          frame.type());
    } catch (GeneralSecurityException e) {
      throw new HandshakeRejectedV24(HandshakeFailureV24.RECORD_FAILED);
    }
  }

  private Received traffic(FrameReaderV24.Frame frame) throws HandshakeRejectedV24 {
    byte[] body = open(receive, frame);
    trafficReceived = true;
    eraseHandshakeKeys();
    if (frame.type() == FrameTypeV24.PING || frame.type() == FrameTypeV24.PONG) {
      HandshakeCodecV24.requireEmpty(body);
      return new Received(
          frame.type() == FrameTypeV24.PING ? Kind.PING : Kind.PONG, List.of(), frame.type());
    }
    if (CommandV24.of(frame.type()).filter(command -> command.allows(inbound)).isPresent()) {
      return new Received(Kind.COMMAND, List.of(), frame.type(), body);
    }
    skipped++;
    return new Received(Kind.SKIPPED, List.of(), frame.type());
  }

  private static byte[] open(RecordKeyV24 key, FrameReaderV24.Frame frame)
      throws HandshakeRejectedV24 {
    try {
      return key.open(frame);
    } catch (GeneralSecurityException e) {
      throw new HandshakeRejectedV24(HandshakeFailureV24.RECORD_FAILED);
    }
  }

  private void eraseHandshakeKeys() {
    if (handshakeSend != null) {
      handshakeSend.erase();
      handshakeReceive.erase();
      handshakeSend = null;
      handshakeReceive = null;
      ownBundle = null;
    }
  }
}
