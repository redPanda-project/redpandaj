package im.redpanda.transport.v24;

import im.redpanda.crypto.Encapsulation;
import im.redpanda.crypto.Kem;
import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.SignatureBlock;
import im.redpanda.crypto.identity.BundleException;
import im.redpanda.crypto.identity.BundleVerifier;
import im.redpanda.crypto.identity.IdentitySpeaker;
import im.redpanda.crypto.identity.VerifiedBundle;
import im.redpanda.crypto.policy.LinkNegotiator;
import im.redpanda.crypto.policy.NegotiatedSuite;
import im.redpanda.crypto.policy.PolicyView;
import im.redpanda.crypto.suite.SuiteRegistry;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.InvalidKeyException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;

/**
 * One side of one protocol-24 handshake (SPEC-crypto-agility §4.2, §4.5): fed with frames, it
 * returns the frames to send and ends either in an {@link EstablishedV24} or in a {@link
 * HandshakeFailureV24}.
 *
 * <pre>
 * dialer                         acceptor
 * ClientHello           -&gt;
 *                       &lt;-       ServerHello, Identity, Verify, Finished
 * [NeedBundle]          -&gt;
 *                       &lt;-       [Identity with the bundle]
 * [Identity, Verify,] Finished -&gt;           [ ] a node, not a light client
 *                       &lt;-       [NeedBundle]
 * [Identity with the bundle] -&gt;
 * </pre>
 *
 * <p>A dialer sends its own flight only after it has authenticated the node. A side that has failed
 * is dead and has erased its keys. No socket, thread or clock: the caller cuts the frames with a
 * {@link FrameReaderV24}, one at a time, sends what is returned in that order, and switches to
 * {@link #established()} for the frames after the last one of the handshake. Calls block for the
 * key and signature operations. Not thread-safe.
 */
public final class HandshakeV24 {

  private static final byte[] SERVER_CONTEXT = "rp24 server".getBytes(StandardCharsets.US_ASCII);
  private static final byte[] CLIENT_CONTEXT = "rp24 client".getBytes(StandardCharsets.US_ASCII);

  private static final byte[] EMPTY = new byte[0];

  /** The key agreement operations that draw randomness or cost time. Tests fix and count them. */
  interface KemOps {
    default KeyPair generate(Kem kem) {
      return kem.generateKeyPair();
    }

    default Encapsulation encapsulate(Kem kem, PublicKey publicKey) throws InvalidKeyException {
      return kem.encapsulate(publicKey);
    }

    default byte[] decapsulate(Kem kem, PrivateKey privateKey, byte[] ciphertext)
        throws GeneralSecurityException {
      return kem.decapsulate(privateKey, ciphertext);
    }
  }

  private static final class PortKemOps implements KemOps {}

  /** What every handshake of one node or client shares. Immutable. */
  public static final class Environment {

    private final SuiteRegistry registry;
    private final Supplier<PolicyView> policy;
    private final BundleVerifier bundles;
    private final Supplier<byte[]> nonces;
    private final KemOps kemOps;

    /**
     * @param registry the LINK suites of this build
     * @param policy the policy in force at the moment of the call, each time as one fixed state
     *     such as {@code PolicyService.current()}
     * @param bundles the bundles of other identities; its signature set rule must follow the policy
     * @param nonces {@value HandshakeCodecV24#NONCE_LENGTH} fresh random bytes per call
     */
    public Environment(
        SuiteRegistry registry,
        Supplier<PolicyView> policy,
        BundleVerifier bundles,
        Supplier<byte[]> nonces) {
      this(registry, policy, bundles, nonces, new PortKemOps());
    }

    Environment(
        SuiteRegistry registry,
        Supplier<PolicyView> policy,
        BundleVerifier bundles,
        Supplier<byte[]> nonces,
        KemOps kemOps) {
      this.registry = registry;
      this.policy = policy;
      this.bundles = bundles;
      this.nonces = nonces;
      this.kemOps = kemOps;
    }
  }

  private enum State {
    START,
    WAIT_CLIENT_HELLO,
    WAIT_SERVER_HELLO,
    /** The acceptor after its flight: the dialer's flight, or before it one NeedBundle. */
    WAIT_CLIENT,
    WAIT_IDENTITY,
    WAIT_VERIFY,
    WAIT_FINISHED,
    WAIT_BUNDLE,
    DONE,
    FAILED
  }

  private final Environment environment;
  private final boolean dialer;

  /** Null for a light client. */
  private final IdentitySpeaker speaker;

  private final int listenPort;
  private final PolicyView policy;
  private final LinkNegotiator negotiator;
  private final TranscriptV24 transcript = new TranscriptV24();

  private State state;
  private HandshakeFailureV24 failure;
  private EstablishedV24 established;

  private NegotiatedSuite suite;
  private KeyScheduleV24 schedule;

  /** The dialer's offer and ephemeral key, until the {@code ServerHello}. */
  private HandshakeCodecV24.Offer offer;

  private PrivateKey ephemeral;

  private boolean peerIsLightClient;
  private boolean bundleSent;
  private HandshakeCodecV24.BundleRef peerRef;
  private VerifiedBundle peerBundle;
  private byte[] signedHash;
  private SignatureBlock peerSignature;

  private HandshakeV24(
      Environment environment, boolean dialer, IdentitySpeaker speaker, int listenPort) {
    this.environment = environment;
    this.dialer = dialer;
    this.speaker = speaker;
    this.listenPort = listenPort;
    this.policy = environment.policy.get();
    this.negotiator = new LinkNegotiator(environment.registry, policy);
    this.state = dialer ? State.START : State.WAIT_CLIENT_HELLO;
  }

  /** The side of a node that opened the connection. */
  public static HandshakeV24 dialer(
      Environment environment, IdentitySpeaker speaker, int listenPort) {
    if (speaker == null) {
      throw new IllegalArgumentException("a node dials with its identity");
    }
    return new HandshakeV24(environment, true, speaker, listenPort);
  }

  /** The dialing side of a light client, which has no transport identity. */
  public static HandshakeV24 lightClient(Environment environment) {
    return new HandshakeV24(environment, true, null, 0);
  }

  /** The side that accepted the connection. */
  public static HandshakeV24 acceptor(Environment environment, IdentitySpeaker speaker) {
    if (speaker == null) {
      throw new IllegalArgumentException("a node accepts with its identity");
    }
    return new HandshakeV24(environment, false, speaker, 0);
  }

  /**
   * The frames to send as soon as the connection stands: the {@code ClientHello} of a dialer,
   * nothing of an acceptor.
   */
  public List<byte[]> start() throws HandshakeRejectedV24 {
    if (!dialer) {
      return List.of();
    }
    if (state != State.START) {
      throw new IllegalStateException("the handshake was started already");
    }
    boolean started = false;
    try {
      Optional<NegotiatedSuite> preferred = negotiator.preferred();
      require(preferred.isPresent(), HandshakeFailureV24.NO_COMMON_SUITE);
      suite = preferred.get();
      KeyPair pair = environment.kemOps.generate(suite.suite().kem());
      ephemeral = pair.privateKey();
      offer =
          new HandshakeCodecV24.Offer(
              speaker == null,
              negotiator.offer(),
              policy.epoch(),
              nonce(),
              pair.publicKey().bytes(),
              listenPort);
      byte[] hello =
          plaintext(FrameTypeV24.CLIENT_HELLO, HandshakeCodecV24.encodeClientHello(offer));
      state = State.WAIT_SERVER_HELLO;
      started = true;
      return List.of(hello);
    } catch (HandshakeRejectedV24 e) {
      failure = e.failure();
      throw e;
    } finally {
      if (!started) {
        fail();
      }
    }
  }

  /** Whether a frame of this type may come now: the predicate of the frame reader. */
  public boolean accepts(byte type) {
    if (state == State.WAIT_CLIENT_HELLO) {
      return type == FrameTypeV24.CLIENT_HELLO;
    }
    if (state == State.WAIT_SERVER_HELLO) {
      return type == FrameTypeV24.SERVER_HELLO;
    }
    if (state == State.WAIT_CLIENT) {
      return (type == FrameTypeV24.NEED_BUNDLE && !bundleSent)
          || type == (peerIsLightClient ? FrameTypeV24.FINISHED : FrameTypeV24.IDENTITY);
    }
    if (state == State.WAIT_IDENTITY || state == State.WAIT_BUNDLE) {
      return type == FrameTypeV24.IDENTITY;
    }
    if (state == State.WAIT_VERIFY) {
      return type == FrameTypeV24.VERIFY;
    }
    return state == State.WAIT_FINISHED && type == FrameTypeV24.FINISHED;
  }

  /** The smallest {@code length} of the next frame: the tag length once frames are encrypted. */
  public int minimumLength() {
    return schedule == null ? 0 : suite.suite().aead().tagLength();
  }

  /**
   * Processes the next frame.
   *
   * @return the frames to send, in this order; often none
   * @throws HandshakeRejectedV24 if the connection has to be closed; this side is dead then
   */
  public List<byte[]> receive(FrameReaderV24.Frame frame) throws HandshakeRejectedV24 {
    if (state == State.FAILED) {
      throw rejected(failure == null ? HandshakeFailureV24.ABORTED : failure);
    }
    if (state == State.DONE) {
      throw new IllegalStateException("the handshake is done");
    }
    boolean processed = false;
    try {
      require(accepts(frame.type()), HandshakeFailureV24.UNEXPECTED_TYPE);
      List<byte[]> send = new ArrayList<>();
      process(frame, send);
      processed = true;
      return send;
    } catch (HandshakeRejectedV24 e) {
      failure = e.failure();
      throw e;
    } finally {
      if (!processed) {
        fail();
      }
    }
  }

  /** The result, once the handshake is done. */
  public Optional<EstablishedV24> established() {
    return Optional.ofNullable(established);
  }

  /**
   * Why the handshake failed; empty if it has not, or was given up by {@link #abort}. {@link
   * HandshakeFailureV24#INTERNAL_ERROR} stands for an unchecked exception that came out of {@link
   * #start} or {@link #receive}.
   */
  public Optional<HandshakeFailureV24> failure() {
    return Optional.ofNullable(failure);
  }

  /**
   * Gives up an unfinished handshake, for a closed connection or a passed deadline, and erases its
   * keys. Does nothing once the handshake is done: the keys then belong to {@link #established()}.
   */
  public void abort() {
    if (state != State.DONE) {
      die();
    }
  }

  private void process(FrameReaderV24.Frame frame, List<byte[]> send) throws HandshakeRejectedV24 {
    if (state == State.WAIT_CLIENT_HELLO) {
      clientHello(frame.body(), send);
    } else if (state == State.WAIT_SERVER_HELLO) {
      serverHello(frame.body());
    } else {
      encrypted(frame.type(), open(frame), send);
    }
  }

  private void encrypted(byte type, byte[] body, List<byte[]> send) throws HandshakeRejectedV24 {
    if (type == FrameTypeV24.NEED_BUNDLE) {
      HandshakeCodecV24.requireEmpty(body);
      bundleSent = true;
      send.add(
          seal(
              FrameTypeV24.IDENTITY,
              HandshakeCodecV24.encodeBundle(speaker.bundle().signedBundle())));
    } else if (state == State.WAIT_BUNDLE) {
      deliveredBundle(body, send);
    } else if (type == FrameTypeV24.IDENTITY) {
      ref(body);
    } else if (type == FrameTypeV24.VERIFY) {
      peerSignature = HandshakeCodecV24.decodeVerify(body, environment.bundles.maxSigKeys());
      transcript.append(type, body);
      state = State.WAIT_FINISHED;
    } else {
      finished(body, send);
    }
  }

  private void clientHello(byte[] body, List<byte[]> send) throws HandshakeRejectedV24 {
    HandshakeCodecV24.Offer received = HandshakeCodecV24.decodeClientHello(body);
    suite = select(received.suites());
    require(negotiator.names(suite, received.shareSuite()), HandshakeFailureV24.RETRY_NEEDED);
    Kem kem = suite.suite().kem();
    byte[] encoded = received.kemPublic();
    require(encoded.length == kem.publicKeyLength(), HandshakeFailureV24.KEM_WRONG_LENGTH);
    PublicKey peerKey;
    try {
      peerKey = kem.publicKey(encoded);
    } catch (InvalidKeyException e) {
      throw rejected(HandshakeFailureV24.KEM_INVALID_KEY);
    }
    peerIsLightClient = received.lightClient();
    transcript.append(FrameTypeV24.CLIENT_HELLO, body);

    Encapsulation encapsulation;
    try {
      encapsulation = environment.kemOps.encapsulate(kem, peerKey);
    } catch (InvalidKeyException e) {
      throw rejected(HandshakeFailureV24.KEM_DEGENERATE_KEY);
    }
    try {
      HandshakeCodecV24.Answer answer =
          new HandshakeCodecV24.Answer(
              received.shareSuite(),
              negotiator.acceptance(),
              policy.epoch(),
              nonce(),
              encapsulation.ciphertext());
      send.add(plaintext(FrameTypeV24.SERVER_HELLO, HandshakeCodecV24.encodeServerHello(answer)));
      deriveHandshakeKeys(encapsulation.sharedSecret());
    } finally {
      encapsulation.destroy();
    }
    ownFlight(SERVER_CONTEXT, send);
    state = State.WAIT_CLIENT;
  }

  private NegotiatedSuite select(List<Integer> offered) throws HandshakeRejectedV24 {
    Optional<NegotiatedSuite> selected;
    try {
      selected = negotiator.select(offered);
    } catch (GeneralSecurityException e) {
      throw rejected(HandshakeFailureV24.BAD_SUITE_LIST);
    }
    require(selected.isPresent(), HandshakeFailureV24.NO_COMMON_SUITE);
    return selected.get();
  }

  private void serverHello(byte[] body) throws HandshakeRejectedV24 {
    Kem kem = suite.suite().kem();
    HandshakeCodecV24.Answer answer =
        HandshakeCodecV24.decodeServerHello(body, offer.suites(), kem.ciphertextLength());
    byte[] secret;
    try {
      secret = environment.kemOps.decapsulate(kem, ephemeral, answer.kemCiphertext());
    } catch (GeneralSecurityException e) {
      throw rejected(HandshakeFailureV24.KEM_DECAPSULATION_REJECTED);
    }
    ephemeral = null;
    transcript.append(FrameTypeV24.SERVER_HELLO, body);
    deriveHandshakeKeys(secret);
    state = State.WAIT_IDENTITY;
  }

  private void ref(byte[] body) throws HandshakeRejectedV24 {
    peerRef = HandshakeCodecV24.decodeBundleRef(body);
    transcript.append(FrameTypeV24.IDENTITY, body);
    signedHash = transcriptHash();
    BundleVerifier.Resolution resolution =
        environment.bundles.resolve(peerRef.fingerprint(), peerRef.seq());
    require(
        resolution.state() != BundleVerifier.RefState.OUTDATED, HandshakeFailureV24.REF_OUTDATED);
    require(
        resolution.state() != BundleVerifier.RefState.REFUSED,
        HandshakeFailureV24.BUNDLE_UNACCEPTABLE);
    peerBundle = resolution.bundle().orElse(null);
    state = State.WAIT_VERIFY;
  }

  private void finished(byte[] body, List<byte[]> send) throws HandshakeRejectedV24 {
    byte[] mac = HandshakeCodecV24.decodeFinished(body, suite.suite().kdf().hashLength());
    byte[] hash = transcriptHash();
    require(
        dialer
            ? schedule.verifyServerFinished(hash, mac)
            : schedule.verifyClientFinished(hash, mac),
        HandshakeFailureV24.MAC_MISMATCH);
    transcript.append(FrameTypeV24.FINISHED, body);
    if (state == State.WAIT_CLIENT) {
      // a light client: nothing to authenticate
      complete(send);
    } else if (peerBundle == null) {
      send.add(seal(FrameTypeV24.NEED_BUNDLE, EMPTY));
      state = State.WAIT_BUNDLE;
    } else {
      authenticate(send);
    }
  }

  private void deliveredBundle(byte[] body, List<byte[]> send) throws HandshakeRejectedV24 {
    byte[] bytes = HandshakeCodecV24.decodeBundle(body);
    try {
      peerBundle =
          environment.bundles.verify(bytes, peerRef.fingerprint(), peerRef.seq(), peerSignature);
    } catch (BundleException e) {
      throw rejected(failureOf(e.reason()));
    }
    authenticate(send);
  }

  static HandshakeFailureV24 failureOf(BundleException.Reason reason) {
    if (reason == BundleException.Reason.UNEXPECTED_REF) {
      return HandshakeFailureV24.BUNDLE_MISMATCH;
    }
    if (reason == BundleException.Reason.SIGNATURE_ALGORITHMS) {
      return HandshakeFailureV24.SIGNATURE_INVALID;
    }
    // an honest peer can run into these: clocks, another connection, another policy, a newer build
    return reason == BundleException.Reason.EXPIRED
            || reason == BundleException.Reason.NOT_AFTER_TOO_FAR
            || reason == BundleException.Reason.SIG_SET
            || reason == BundleException.Reason.SIG_KEY_UNKNOWN_ALGORITHM
            || reason == BundleException.Reason.SEQ_NOT_HIGHER
        ? HandshakeFailureV24.BUNDLE_UNACCEPTABLE
        : HandshakeFailureV24.BUNDLE_REFUSED;
  }

  private void authenticate(List<byte[]> send) throws HandshakeRejectedV24 {
    require(
        environment.bundles.verifySignature(
            peerBundle, dialer ? SERVER_CONTEXT : CLIENT_CONTEXT, signedHash, peerSignature),
        HandshakeFailureV24.SIGNATURE_INVALID);
    complete(send);
  }

  /** The end of both sides: the policy of this moment, the dialer's flight, the traffic keys. */
  private void complete(List<byte[]> send) throws HandshakeRejectedV24 {
    require(
        negotiator.stillAcceptable(suite, environment.policy.get()),
        HandshakeFailureV24.SUITE_NOT_ACCEPTED);
    require(
        peerBundle == null || environment.bundles.isAcceptable(peerBundle),
        HandshakeFailureV24.BUNDLE_UNACCEPTABLE);
    // another connection may have brought a newer bundle of the peer meanwhile
    require(
        peerRef == null
            || environment.bundles.resolve(peerRef.fingerprint(), peerRef.seq()).state()
                != BundleVerifier.RefState.OUTDATED,
        HandshakeFailureV24.REF_OUTDATED);
    if (dialer) {
      if (speaker == null) {
        ownFinished(send);
      } else {
        ownFlight(CLIENT_CONTEXT, send);
      }
    }
    KeyScheduleV24.Traffic traffic = schedule.traffic(transcriptHash());
    schedule.erase();
    boolean answersNeedBundle = dialer && speaker != null;
    if (!answersNeedBundle) {
      eraseHandshakeKeys();
    }
    established =
        new EstablishedV24(
            suite,
            dialer,
            speaker == null && dialer,
            peerBundle == null ? null : peerBundle.fingerprint(),
            dialer ? traffic.client() : traffic.server(),
            dialer ? traffic.server() : traffic.client(),
            answersNeedBundle ? schedule.clientHandshake() : null,
            answersNeedBundle ? schedule.serverHandshake() : null,
            answersNeedBundle
                ? HandshakeCodecV24.encodeBundle(speaker.bundle().signedBundle())
                : null);
    state = State.DONE;
  }

  /** {@code Identity} with the own ref, {@code Verify} and {@code Finished}. */
  private void ownFlight(byte[] context, List<byte[]> send) throws HandshakeRejectedV24 {
    byte[] identity =
        HandshakeCodecV24.encodeBundleRef(
            new HandshakeCodecV24.BundleRef(speaker.fingerprint(), speaker.seq()));
    send.add(sealAndRecord(FrameTypeV24.IDENTITY, identity));
    SignatureBlock signature;
    try {
      signature = speaker.sign(context, transcriptHash());
    } catch (InvalidKeyException e) {
      throw new IllegalStateException("the own operational keys cannot sign", e);
    }
    send.add(sealAndRecord(FrameTypeV24.VERIFY, HandshakeCodecV24.encodeVerify(signature)));
    ownFinished(send);
  }

  private void ownFinished(List<byte[]> send) throws HandshakeRejectedV24 {
    byte[] hash = transcriptHash();
    byte[] mac = dialer ? schedule.clientFinished(hash) : schedule.serverFinished(hash);
    send.add(sealAndRecord(FrameTypeV24.FINISHED, HandshakeCodecV24.encodeFinished(mac)));
  }

  /** Overwrites {@code kemSecret}, whether the keys come out or not. */
  private void deriveHandshakeKeys(byte[] kemSecret) {
    try {
      schedule = new KeyScheduleV24(suite, kemSecret, transcriptHash());
    } finally {
      Arrays.fill(kemSecret, (byte) 0);
    }
  }

  private byte[] transcriptHash() {
    return transcript.hash(suite.suite().kdf());
  }

  private byte[] nonce() {
    byte[] nonce = environment.nonces.get();
    if (nonce.length != HandshakeCodecV24.NONCE_LENGTH) {
      throw new IllegalStateException("the nonce source returned " + nonce.length + " bytes");
    }
    return nonce;
  }

  private byte[] plaintext(byte type, byte[] body) {
    transcript.append(type, body);
    return HandshakeCodecV24.frame(type, body);
  }

  private byte[] sealAndRecord(byte type, byte[] body) throws HandshakeRejectedV24 {
    transcript.append(type, body);
    return seal(type, body);
  }

  private byte[] seal(byte type, byte[] body) throws HandshakeRejectedV24 {
    try {
      return (dialer ? schedule.clientHandshake() : schedule.serverHandshake()).seal(type, body);
    } catch (GeneralSecurityException e) {
      throw rejected(HandshakeFailureV24.RECORD_FAILED);
    }
  }

  private byte[] open(FrameReaderV24.Frame frame) throws HandshakeRejectedV24 {
    try {
      return (dialer ? schedule.serverHandshake() : schedule.clientHandshake()).open(frame);
    } catch (GeneralSecurityException e) {
      throw rejected(HandshakeFailureV24.RECORD_FAILED);
    }
  }

  private void eraseHandshakeKeys() {
    schedule.clientHandshake().erase();
    schedule.serverHandshake().erase();
  }

  /** Ends this side after a failed call; without a reason so far, the error is an unchecked one. */
  private void fail() {
    if (failure == null) {
      failure = HandshakeFailureV24.INTERNAL_ERROR;
    }
    die();
  }

  private void die() {
    state = State.FAILED;
    ephemeral = null;
    if (schedule != null) {
      schedule.erase();
      eraseHandshakeKeys();
    }
  }

  private static void require(boolean rule, HandshakeFailureV24 reason)
      throws HandshakeRejectedV24 {
    if (!rule) {
      throw rejected(reason);
    }
  }

  private static HandshakeRejectedV24 rejected(HandshakeFailureV24 reason) {
    return new HandshakeRejectedV24(reason);
  }
}
