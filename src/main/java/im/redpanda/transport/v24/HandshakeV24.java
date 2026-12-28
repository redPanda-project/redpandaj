package im.redpanda.transport.v24;

import im.redpanda.crypto.Encapsulation;
import im.redpanda.crypto.Kem;
import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.SignatureBlock;
import im.redpanda.crypto.identity.BundleException;
import im.redpanda.crypto.identity.BundleVerifier;
import im.redpanda.crypto.identity.Fingerprint;
import im.redpanda.crypto.identity.IdentitySpeaker;
import im.redpanda.crypto.identity.VerifiedBundle;
import im.redpanda.crypto.policy.LinkNegotiator;
import im.redpanda.crypto.policy.NegotiatedSuite;
import im.redpanda.crypto.policy.PolicyDecision;
import im.redpanda.crypto.policy.PolicyResult;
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
 *                       &lt;-       [ServerHello(retry)]   the key share is for another suite
 * [ClientHello]         -&gt;
 *                       &lt;-       ServerHello, [PolicyOffer], Identity, Verify, Finished
 * [PolicyOffer]         -&gt;
 * [NeedBundle]          -&gt;
 *                       &lt;-       [Identity with the bundle]
 * [Identity, Verify,] Finished -&gt;           [ ] a node, not a light client
 *                       &lt;-       [NeedBundle]
 * [Identity with the bundle] -&gt;
 * </pre>
 *
 * <p>Without a suite both accept, the acceptor answers the {@code ClientHello} with an {@code
 * Alert} that carries its policy, and a dialer with a newer one sends a {@code PolicyOffer} back.
 * The side whose hello named the higher policy epoch sends its policy once; the other one applies
 * it before it judges the suite and the signature set at the end.
 *
 * <p>A dialer is done with its {@code Finished} and may send traffic right behind it. An acceptor
 * that still waits for the dialer's bundle holds such frames unopened, up to the registry value,
 * and hands them on with its {@link EstablishedV24}; in every other state traffic before the end
 * closes.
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

  /** The crypto policy of one side as it stands: what it allows and the bytes it was made of. */
  public record Held(PolicyView view, Supplier<byte[]> signedPolicy) {}

  /** Where the policy of one side comes from and where a received one goes. */
  public interface Policies {

    /** The policy in force at the moment of the call, as one fixed state. */
    Held current();

    /**
     * Takes a {@code SignedPolicy} the other side has sent and applies it if it is newer and valid.
     * May block for signature verification and the disk.
     */
    PolicyResult accept(byte[] signedPolicy);
  }

  /** What every handshake of one node or client shares. Immutable. */
  public static final class Environment {

    private final SuiteRegistry registry;
    private final Policies policies;
    private final BundleVerifier bundles;
    private final Supplier<byte[]> nonces;
    private final KemOps kemOps;

    /**
     * @param registry the LINK suites of this build
     * @param policies the policy of this side, and where one of the other side goes
     * @param bundles the bundles of other identities; its signature set rule must follow the policy
     * @param nonces {@value HandshakeCodecV24#NONCE_LENGTH} fresh random bytes per call
     */
    public Environment(
        SuiteRegistry registry,
        Policies policies,
        BundleVerifier bundles,
        Supplier<byte[]> nonces) {
      this(registry, policies, bundles, nonces, new PortKemOps());
    }

    Environment(
        SuiteRegistry registry,
        Policies policies,
        BundleVerifier bundles,
        Supplier<byte[]> nonces,
        KemOps kemOps) {
      this.registry = registry;
      this.policies = policies;
      this.bundles = bundles;
      this.nonces = nonces;
      this.kemOps = kemOps;
    }
  }

  private enum State {
    START,
    WAIT_CLIENT_HELLO,
    WAIT_SERVER_HELLO,
    /** The acceptor after its retry. */
    WAIT_SECOND_HELLO,
    /** The acceptor after its flight: the dialer's flight, or before it one NeedBundle. */
    WAIT_CLIENT,
    WAIT_IDENTITY,
    WAIT_VERIFY,
    WAIT_FINISHED,
    WAIT_BUNDLE,
    DONE,
    /**
     * No common suite: the acceptor has sent its {@code Alert}, or the dialer has answered one with
     * its newer policy. The other side or the deadline ends the connection.
     */
    ALERTED,
    FAILED
  }

  private final Environment environment;
  private final boolean dialer;

  /** Null for a light client. */
  private final IdentitySpeaker speaker;

  private final int listenPort;

  /** The listening port the hello of a dialer named; 0 on the dialing side. */
  private int peerListenPort;

  /** The identity a dialer expects at the other end; null for any. */
  private final Fingerprint pinned;

  /** The policy of the start: the one of the own hello, and the one that is sent. */
  private final Held held;

  private final LinkNegotiator negotiator;
  private final TranscriptV24 transcript = new TranscriptV24();

  /** Traffic of a dialer whose bundle an acceptor waits for. */
  private final EarlyFramesV24 earlyFrames = new EarlyFramesV24();

  private State state;
  private HandshakeFailureV24 failure;
  private EstablishedV24 established;

  private NegotiatedSuite suite;
  private KeyScheduleV24 schedule;

  /**
   * The dialer's last hello; at the acceptor the first one, between its retry and the second one.
   */
  private HandshakeCodecV24.Offer offer;

  /** The dialer's key until the final {@code ServerHello}. */
  private PrivateKey ephemeral;

  /** The retry a dialer has followed. */
  private HandshakeCodecV24.Answer retried;

  /** The policy epoch of the other side's hello; 0 before it. */
  private long peerEpoch;

  private boolean policyReceived;

  /** The suites of the other side's hello. */
  private List<Integer> peerSuites = List.of();

  /** Whether an answer of the other side left a newer policy in force than the held one. */
  private boolean appliedPolicy;

  private boolean peerIsLightClient;
  private boolean bundleSent;
  private HandshakeCodecV24.BundleRef peerRef;
  private VerifiedBundle peerBundle;
  private byte[] signedHash;
  private SignatureBlock peerSignature;

  private HandshakeV24(
      Environment environment,
      boolean dialer,
      IdentitySpeaker speaker,
      int listenPort,
      Fingerprint pinned) {
    this.pinned = pinned;
    this.environment = environment;
    this.dialer = dialer;
    this.speaker = speaker;
    this.listenPort = listenPort;
    this.held = environment.policies.current();
    this.negotiator = new LinkNegotiator(environment.registry, held.view());
    this.state = dialer ? State.START : State.WAIT_CLIENT_HELLO;
  }

  /** The side of a node that opened the connection. */
  public static HandshakeV24 dialer(
      Environment environment, IdentitySpeaker speaker, int listenPort) {
    return dialer(environment, speaker, listenPort, null);
  }

  /**
   * The side of a node that opened the connection to a pinned address.
   *
   * @param pinned the identity expected there, or null; a ref that names another one ends the
   *     handshake before any signature is checked and before this side shows its own identity
   */
  public static HandshakeV24 dialer(
      Environment environment, IdentitySpeaker speaker, int listenPort, Fingerprint pinned) {
    if (speaker == null) {
      throw new IllegalArgumentException("a node dials with its identity");
    }
    return new HandshakeV24(environment, true, speaker, listenPort, pinned);
  }

  /** The dialing side of a light client, which has no transport identity. */
  public static HandshakeV24 lightClient(Environment environment) {
    return new HandshakeV24(environment, true, null, 0, null);
  }

  /** The side that accepted the connection. */
  public static HandshakeV24 acceptor(Environment environment, IdentitySpeaker speaker) {
    if (speaker == null) {
      throw new IllegalArgumentException("a node accepts with its identity");
    }
    return new HandshakeV24(environment, false, speaker, 0, null);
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
              held.view().epoch(),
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
    if (type == FrameTypeV24.POLICY_OFFER) {
      return policyDue();
    }
    if (state == State.WAIT_CLIENT_HELLO || state == State.WAIT_SECOND_HELLO) {
      return type == FrameTypeV24.CLIENT_HELLO;
    }
    if (state == State.WAIT_SERVER_HELLO) {
      return type == FrameTypeV24.SERVER_HELLO || (type == FrameTypeV24.ALERT && retried == null);
    }
    if (state == State.WAIT_CLIENT) {
      return (type == FrameTypeV24.NEED_BUNDLE && !bundleSent)
          || type == (peerIsLightClient ? FrameTypeV24.FINISHED : FrameTypeV24.IDENTITY);
    }
    if (state == State.WAIT_IDENTITY) {
      return type == FrameTypeV24.IDENTITY;
    }
    if (state == State.WAIT_BUNDLE) {
      return type == FrameTypeV24.IDENTITY || isEarly(type);
    }
    if (state == State.WAIT_VERIFY) {
      return type == FrameTypeV24.VERIFY;
    }
    return state == State.WAIT_FINISHED && type == FrameTypeV24.FINISHED;
  }

  /**
   * Whether a frame of this type and length can still be taken: the room of the frame reader. False
   * only for a frame that would have to be held beyond the registry value.
   */
  public boolean holds(byte type, long length) {
    return !isEarly(type) || earlyFrames.holds(length);
  }

  /** Traffic before the end: only the dialer can have finished before the acceptor. */
  private boolean isEarly(byte type) {
    return state == State.WAIT_BUNDLE && !dialer && !FrameTypeV24.isHandshake(type);
  }

  /**
   * One {@code PolicyOffer}, from a side whose hello named a higher epoch, until its {@code
   * Finished}. The epoch is known only after the final hello of that side.
   */
  private boolean policyDue() {
    boolean beforeFinished =
        state == State.WAIT_CLIENT
            || state == State.WAIT_IDENTITY
            || state == State.WAIT_VERIFY
            || state == State.WAIT_FINISHED
            || state == State.ALERTED;
    return beforeFinished && !policyReceived && peerEpoch > held.view().epoch();
  }

  /**
   * The smallest {@code length} of the next frame of this type: the tag length of an encrypted
   * frame.
   */
  public int minimumLength(byte type) {
    return schedule == null || type == FrameTypeV24.POLICY_OFFER
        ? 0
        : suite.suite().aead().tagLength();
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
   * What the two sides of a finished handshake agreed on, to be judged again under a later policy.
   *
   * @throws IllegalStateException before the handshake is done
   */
  public LinkTermsV24 terms() {
    if (state != State.DONE) {
      throw new IllegalStateException("the handshake is not done");
    }
    return new LinkTermsV24(
        environment.registry,
        negotiator,
        suite,
        peerBundle,
        peerEpoch,
        held.view().epoch(),
        peerSuites);
  }

  /** On the accepting side: the port the dialer says it listens on, a claim and no proof. */
  public int peerListenPort() {
    return peerListenPort;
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
   * Whether a policy newer than the one held at the start was in force after this side had handed
   * on the policy of the other side, whoever applied it.
   */
  public boolean appliedPolicy() {
    return appliedPolicy;
  }

  /** Whether the dialer's private KEM key is still referenced; for tests. */
  boolean holdsEphemeralKey() {
    return ephemeral != null;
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
    if (frame.type() == FrameTypeV24.POLICY_OFFER) {
      policyOffer(frame.body());
    } else if (state == State.WAIT_CLIENT_HELLO) {
      clientHello(frame.body(), send);
    } else if (state == State.WAIT_SECOND_HELLO) {
      secondClientHello(frame.body(), send);
    } else if (frame.type() == FrameTypeV24.ALERT) {
      alert(frame.body(), send);
    } else if (state == State.WAIT_SERVER_HELLO) {
      serverHello(frame.body(), send);
    } else if (isEarly(frame.type())) {
      require(holds(frame.type(), frame.body().length), HandshakeFailureV24.EARLY_FRAMES_TOO_LONG);
      earlyFrames.add(frame);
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
    peerEpoch = received.policyEpoch();
    peerIsLightClient = received.lightClient();
    peerSuites = received.suites();
    Optional<NegotiatedSuite> selected = select(received.suites());
    if (selected.isEmpty()) {
      send.add(
          HandshakeCodecV24.frame(
              FrameTypeV24.ALERT,
              HandshakeCodecV24.encodeAlert(
                  HandshakeCodecV24.ALERT_NO_COMMON_SUITE, held.signedPolicy().get())));
      state = State.ALERTED;
      return;
    }
    suite = selected.get();
    transcript.append(FrameTypeV24.CLIENT_HELLO, body);
    if (negotiator.names(suite, received.shareSuite())) {
      answer(received, send);
    } else {
      retry(received, send);
    }
  }

  /** Asks for a key share of the selected suite; costs no key operation and no signature. */
  private void retry(HandshakeCodecV24.Offer first, List<byte[]> send) {
    int selected =
        first.suites().stream()
            .filter(number -> negotiator.names(suite, number))
            .findFirst()
            .orElseThrow();
    offer = first;
    transcript.retry(suite.suite().kdf());
    HandshakeCodecV24.Answer retry =
        new HandshakeCodecV24.Answer(
            selected, negotiator.acceptance(), held.view().epoch(), nonce(), EMPTY, true);
    send.add(plaintext(FrameTypeV24.SERVER_HELLO, HandshakeCodecV24.encodeServerHello(retry)));
    state = State.WAIT_SECOND_HELLO;
  }

  private void secondClientHello(byte[] body, List<byte[]> send) throws HandshakeRejectedV24 {
    HandshakeCodecV24.Offer received = HandshakeCodecV24.decodeSecondClientHello(body);
    require(received.repeats(offer), HandshakeFailureV24.BAD_RETRY);
    require(negotiator.names(suite, received.shareSuite()), HandshakeFailureV24.BAD_SHARE_SUITE);
    offer = null;
    transcript.append(FrameTypeV24.CLIENT_HELLO, body);
    answer(received, send);
  }

  /** The acceptor's flight for a hello with a key share of the selected suite. */
  private void answer(HandshakeCodecV24.Offer received, List<byte[]> send)
      throws HandshakeRejectedV24 {
    peerListenPort = received.listenPort();
    Kem kem = suite.suite().kem();
    byte[] encoded = received.kemPublic();
    require(encoded.length == kem.publicKeyLength(), HandshakeFailureV24.KEM_WRONG_LENGTH);
    PublicKey peerKey;
    try {
      peerKey = kem.publicKey(encoded);
    } catch (InvalidKeyException e) {
      throw rejected(HandshakeFailureV24.KEM_INVALID_KEY);
    }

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
              held.view().epoch(),
              nonce(),
              encapsulation.ciphertext());
      send.add(plaintext(FrameTypeV24.SERVER_HELLO, HandshakeCodecV24.encodeServerHello(answer)));
      deriveHandshakeKeys(encapsulation.sharedSecret());
    } finally {
      encapsulation.destroy();
    }
    offerPolicyIfNewer(send);
    ownFlight(SERVER_CONTEXT, send);
    state = State.WAIT_CLIENT;
  }

  /** The selected suite, or empty if the policy of the start accepts none of the offered. */
  private Optional<NegotiatedSuite> select(List<Integer> offered) throws HandshakeRejectedV24 {
    try {
      return negotiator.select(offered);
    } catch (GeneralSecurityException e) {
      throw rejected(HandshakeFailureV24.BAD_SUITE_LIST);
    }
  }

  private void serverHello(byte[] body, List<byte[]> send) throws HandshakeRejectedV24 {
    Kem kem = suite.suite().kem();
    HandshakeCodecV24.Answer answer =
        HandshakeCodecV24.decodeServerHello(
            body, offer.suites(), offer.shareSuite(), kem.ciphertextLength());
    require(
        retried == null
            || (!answer.retry()
                && answer.suites().equals(retried.suites())
                && answer.policyEpoch() == retried.policyEpoch()),
        HandshakeFailureV24.BAD_RETRY);
    if (answer.retry()) {
      followRetry(answer, body, send);
      return;
    }
    byte[] secret;
    try {
      secret = environment.kemOps.decapsulate(kem, ephemeral, answer.kemCiphertext());
    } catch (GeneralSecurityException e) {
      throw rejected(HandshakeFailureV24.KEM_DECAPSULATION_REJECTED);
    }
    ephemeral = null;
    transcript.append(FrameTypeV24.SERVER_HELLO, body);
    deriveHandshakeKeys(secret);
    peerEpoch = answer.policyEpoch();
    peerSuites = answer.suites();
    offerPolicyIfNewer(send);
    state = State.WAIT_IDENTITY;
  }

  /** The second hello: the first one with a key share of the suite the node has selected. */
  private void followRetry(HandshakeCodecV24.Answer retry, byte[] body, List<byte[]> send)
      throws HandshakeRejectedV24 {
    suite =
        select(List.of(retry.selectedSuite()))
            .orElseThrow(() -> rejected(HandshakeFailureV24.BAD_SELECTED_SUITE));
    KeyPair pair = environment.kemOps.generate(suite.suite().kem());
    ephemeral = pair.privateKey();
    offer = offer.retried(retry.selectedSuite(), pair.publicKey().bytes());
    retried = retry;
    transcript.retry(suite.suite().kdf());
    transcript.append(FrameTypeV24.SERVER_HELLO, body);
    send.add(plaintext(FrameTypeV24.CLIENT_HELLO, HandshakeCodecV24.encodeClientHello(offer)));
  }

  private void offerPolicyIfNewer(List<byte[]> send) {
    if (held.view().epoch() > peerEpoch) {
      send.add(policyFrame());
    }
  }

  /** {@code PolicyOffer}: in plaintext and not part of the transcript. */
  private byte[] policyFrame() {
    return HandshakeCodecV24.frame(
        FrameTypeV24.POLICY_OFFER, HandshakeCodecV24.encodePolicyOffer(held.signedPolicy().get()));
  }

  /**
   * Hands the policy of the other side on. Whether it changes anything is judged where the suite
   * and the signature set are judged, at the end.
   */
  private void policyOffer(byte[] body) throws HandshakeRejectedV24 {
    PolicyResult result = accept(HandshakeCodecV24.decodePolicyOffer(body));
    policyReceived = true;
    require(!result.countsAgainstSender(peerEpoch), HandshakeFailureV24.POLICY_REJECTED);
    require(state != State.ALERTED, HandshakeFailureV24.NO_COMMON_SUITE);
  }

  /**
   * The node accepts none of the offered suites. Its policy is taken like any other; the dialer
   * closes, unless the node is the one behind.
   */
  private void alert(byte[] body, List<byte[]> send) throws HandshakeRejectedV24 {
    HandshakeCodecV24.AlertMessage alert = HandshakeCodecV24.decodeAlert(body);
    require(alert.code() == HandshakeCodecV24.ALERT_NO_COMMON_SUITE, HandshakeFailureV24.BAD_ALERT);
    PolicyResult result = accept(alert.signedPolicy());
    // the node takes an offer only if the epoch of the own hello is the higher one. While the own
    // store fails, the epochs are not compared, and the answer is NOT_STORED for an older one too
    boolean olderByDecision =
        result.decision() == PolicyDecision.LOWER_EPOCH
            || result.decision() == PolicyDecision.BELOW_FLOOR
            || (result.decision() == PolicyDecision.NOT_STORED && result.epoch() > 0);
    require(
        olderByDecision && result.epoch() < held.view().epoch(),
        HandshakeFailureV24.NO_COMMON_SUITE);
    ephemeral = null;
    send.add(policyFrame());
    state = State.ALERTED;
  }

  /**
   * Hands a policy of the other side on and notes whether a newer one than the held one is in force
   * afterwards, whoever applied it.
   */
  private PolicyResult accept(byte[] signedPolicy) {
    PolicyResult result = environment.policies.accept(signedPolicy);
    appliedPolicy |= environment.policies.current().view().epoch() > held.view().epoch();
    return result;
  }

  private void ref(byte[] body) throws HandshakeRejectedV24 {
    peerRef = HandshakeCodecV24.decodeBundleRef(body);
    if (pinned != null && !pinned.equals(peerRef.fingerprint())) {
      throw new HandshakeRejectedV24(HandshakeFailureV24.PIN_MISMATCH, peerRef.fingerprint());
    }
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
    PolicyView inForce = environment.policies.current().view();
    require(negotiator.stillAcceptable(suite, inForce), HandshakeFailureV24.SUITE_NOT_ACCEPTED);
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
            negotiator.name(suite),
            negotiator.isSunset(suite, inForce),
            peerBundle == null ? null : peerBundle.fingerprint(),
            inbound(),
            dialer ? traffic.client() : traffic.server(),
            dialer ? traffic.server() : traffic.client(),
            answersNeedBundle ? schedule.clientHandshake() : null,
            answersNeedBundle ? schedule.serverHandshake() : null,
            answersNeedBundle
                ? HandshakeCodecV24.encodeBundle(speaker.bundle().signedBundle())
                : null,
            earlyFrames);
    state = State.DONE;
  }

  /** How the traffic of the other side is directed. */
  private CommandV24.Direction inbound() {
    if (speaker == null) {
      return CommandV24.Direction.TO_CLIENT;
    }
    return peerBundle == null ? CommandV24.Direction.FROM_CLIENT : CommandV24.Direction.NODE;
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
    earlyFrames.clear();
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
