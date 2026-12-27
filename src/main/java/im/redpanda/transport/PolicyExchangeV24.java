package im.redpanda.transport;

import im.redpanda.core.NodePolicy;
import im.redpanda.crypto.identity.BundleVerifier;
import im.redpanda.crypto.identity.Fingerprint;
import im.redpanda.crypto.policy.AppliedPolicy;
import im.redpanda.crypto.policy.PolicyDecision;
import im.redpanda.crypto.policy.PolicyResult;
import im.redpanda.crypto.proto.MalformedCryptoMessageException;
import im.redpanda.identity.crypt.SecureRandoms;
import im.redpanda.transport.v24.CommandV24;
import im.redpanda.transport.v24.LinkTermsV24;
import im.redpanda.transport.v24.ServiceCodecV24;
import java.time.Duration;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.BooleanSupplier;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * How the crypto policy spreads over the links of a node and how a new one reaches them (the
 * comments of "Protocol 24 services" in {@code crypto.proto}).
 *
 * <p><b>Spreading.</b> A side announces a higher epoch, the other asks for the policy, one request
 * open per link, and applies the answer on a task of that link. A side delivers a higher epoch at
 * once and the same one again after {@link #REPEAT}, {@link #MAX_DELIVERIES} times at most. A
 * delivered policy that is at fault closes the link.
 *
 * <p><b>Applying.</b> After a change, links whose suite or whose bundle signature set the policy
 * refuses are closed, once the node's own new bundle is out or {@link #PUBLISH_WAIT} is over; for a
 * refused signature set the other side also gets time to sign anew. A link with a hello epoch below
 * the one in effect, on either side, whose suite is not the first one both sides can use is closed
 * by its dialer, which then dials again: {@link #MAX_RENEWALS} times at most per node and epoch,
 * counted for the latest {@link #MAX_RENEWED_NODES} nodes. For {@link #GRACE} after the start and
 * after a change a dial refused for bundle, suite or policy does not count as failed.
 *
 * <p>All times come from the clock of the links. The state of a link is guarded by itself; nothing
 * is sent or closed under it.
 */
final class PolicyExchangeV24 {

  private static final Logger logger = LogManager.getLogger();

  /** How long a request is open. */
  static final Duration ANSWER_DEADLINE = Duration.ofSeconds(15);

  /** How long after an unsuccessful try the next request on the same link waits. */
  static final Duration PAUSE = Duration.ofSeconds(65);

  /** How long after a delivery the same epoch is delivered again at the earliest. */
  static final Duration REPEAT = Duration.ofSeconds(60);

  /** Deliveries of one epoch on one link, the first one included. */
  static final int MAX_DELIVERIES = 5;

  /** The longest wait for the own bundle before refused links are closed anyway. */
  static final Duration PUBLISH_WAIT = Duration.ofSeconds(60);

  static final Duration GRACE = Duration.ofMinutes(5);

  /** Renewals of links to one node for one epoch. */
  static final int MAX_RENEWALS = 2;

  /** Nodes whose renewals are counted for one epoch; a further one replaces the oldest. */
  static final int MAX_RENEWED_NODES = 1024;

  static final Duration CLOSE_EARLIEST = Duration.ofSeconds(5);
  static final Duration CLOSE_LATEST = Duration.ofSeconds(20);
  static final Duration RENEW_EARLIEST = Duration.ofSeconds(10);
  static final Duration RENEW_LATEST = Duration.ofSeconds(120);

  /**
   * How long after a change the close of a link with a refused signature set waits for the other
   * side to name the new epoch. The close follows {@link #CLOSE_EARLIEST} to {@link #CLOSE_LATEST}
   * after that wait and the one for the own bundle are over, so up to {@link #PUBLISH_WAIT} plus
   * {@link #CLOSE_LATEST} after the change, and a round of the timer.
   */
  static final Duration PEER_WAIT = PUBLISH_WAIT.minus(CLOSE_LATEST);

  /** The state of one established link. */
  static final class State {
    private final LinkTermsV24 terms;

    // guarded by this
    private boolean attached;

    private long attachedNanos;

    /** The highest epoch the other side has named. */
    private long peerEpoch;

    /** The highest epoch announced to the other side. */
    private long announced;

    private long deliveredEpoch;
    private long deliveredNanos;
    private int deliveries;

    /** The epoch of the open request, 0 if none is open. */
    private long requested;

    private long requestedNanos;

    /** Set while the answer to the open request is being applied: it cannot time out then. */
    private boolean judging;

    private boolean paused;
    private long pausedUntilNanos;

    /** The epoch {@link #closeAtNanos} was drawn for, 0 while the link is not refused. */
    private long refusedEpoch;

    private long closeAtNanos;

    /** The epoch {@link #renewAtNanos} was drawn for. */
    private long renewEpoch;

    private long renewAtNanos;

    State(LinkTermsV24 terms) {
      this.terms = terms;
      this.peerEpoch = terms.peerEpoch();
    }

    /** The highest epoch the other side has named. */
    synchronized long peerEpoch() {
      return peerEpoch;
    }

    /** Whether the link takes services. */
    synchronized boolean isAttached() {
      return attached;
    }
  }

  /** The last change of the policy. */
  private record Change(long epoch, long nanos) {}

  private final LinksV24 links;
  private final NodePolicy policy;
  private final BundleVerifier bundles;

  /** Whether the node's own bundle for the policy in effect is out; replaced in tests. */
  volatile BooleanSupplier published;

  private volatile Change change;

  /** When the node started or the policy last changed. */
  private volatile long graceFromNanos;

  // guarded by itself: renewals per node in the order they were first counted, all for the epoch
  // renewalsEpoch
  private final Map<Fingerprint, Integer> renewals = new LinkedHashMap<>();
  private long renewalsEpoch;

  PolicyExchangeV24(
      LinksV24 links, NodePolicy policy, BundleVerifier bundles, BooleanSupplier published) {
    this.links = links;
    this.policy = policy;
    this.bundles = bundles;
    this.published = published;
    this.graceFromNanos = links.nanoTime();
  }

  /** Follows the policy from now on. */
  void start() {
    policy.addListener(this::changed);
  }

  void register(CommandDispatcherV24 commands) {
    commands.register(CommandV24.POLICY_ANNOUNCE, null, this::announce);
    commands.register(CommandV24.POLICY_REQUEST, null, this::request);
    commands.register(CommandV24.POLICY_ANSWER, null, this::answer);
  }

  /**
   * Whether the node started or the policy changed less than {@link #GRACE} ago. After a start too:
   * the node cannot tell which policy the others have seen, and nobody else can start this time.
   */
  boolean inGrace() {
    return links.nanoTime() - graceFromNanos < GRACE.toNanos();
  }

  /** The epoch of the last change this exchange has been told of, 0 before the first one. */
  long changedEpoch() {
    Change last = change;
    return last == null ? 0 : last.epoch();
  }

  /**
   * The link takes services now. Its policy may have changed during the handshake, and the policy
   * the other side's hello has promised may not have arrived.
   */
  void attached(LinkV24 link) {
    State state = link.policyState();
    if (state == null) {
      return;
    }
    long own;
    boolean announce;
    boolean request;
    synchronized (state) {
      // under the lock: a change either is seen here or finds the link attached
      own = policy.current().epoch();
      state.attached = true;
      state.attachedNanos = links.nanoTime();
      announce = own > state.terms.peerEpoch() || own > state.terms.ownEpoch();
      if (announce) {
        state.announced = own;
      }
      request = requestDue(state, own, links.nanoTime());
    }
    if (announce) {
      sendAnnounce(link, own);
    }
    if (request) {
      sendRequest(link);
    }
  }

  /** A listener of {@link NodePolicy}: queues one announcement per link that has not heard it. */
  private void changed(AppliedPolicy applied) {
    long epoch = applied.epoch();
    long now = links.nanoTime();
    change = new Change(epoch, now);
    graceFromNanos = now;
    for (LinkV24 link : links.links()) {
      State state = link.policyState();
      if (state == null) {
        continue;
      }
      synchronized (state) {
        // also to a side that is known to have this epoch: it cannot know that this one has it,
        // and renews its link only then
        if (!state.attached || state.announced >= epoch) {
          continue;
        }
        state.announced = epoch;
      }
      sendAnnounce(link, epoch);
    }
  }

  private static void sendAnnounce(LinkV24 link, long epoch) {
    link.send(CommandV24.POLICY_ANNOUNCE.type(), ServiceCodecV24.encodePolicyAnnounce(epoch));
  }

  private static void sendRequest(LinkV24 link) {
    link.send(CommandV24.POLICY_REQUEST.type(), new byte[0]);
  }

  /** Ends a request that is past its deadline. Holds the lock of {@code state}. */
  private static void expire(State state, long now) {
    if (state.requested != 0
        && !state.judging
        && now - state.requestedNanos >= ANSWER_DEADLINE.toNanos()) {
      state.requested = 0;
      pause(state, state.requestedNanos + ANSWER_DEADLINE.toNanos());
    }
  }

  private static void pause(State state, long from) {
    state.paused = true;
    state.pausedUntilNanos = from + PAUSE.toNanos();
  }

  /** Opens a request if one is due. Holds the lock of {@code state}. */
  private static boolean requestDue(State state, long own, long now) {
    expire(state, now);
    if (state.paused && now - state.pausedUntilNanos >= 0) {
      state.paused = false;
    }
    if (!state.attached || state.requested != 0 || state.paused || state.peerEpoch <= own) {
      return false;
    }
    state.requested = state.peerEpoch;
    state.requestedNanos = now;
    return true;
  }

  private void announce(CommandDispatcherV24.Request command)
      throws MalformedCryptoMessageException {
    long epoch = ServiceCodecV24.decodePolicyAnnounce(command.body());
    LinkV24 link = command.link();
    State state = link.policyState();
    if (state == null) {
      return;
    }
    boolean request;
    synchronized (state) {
      state.peerEpoch = Math.max(state.peerEpoch, epoch);
      request = requestDue(state, policy.current().epoch(), links.nanoTime());
    }
    if (request) {
      sendRequest(link);
    }
  }

  private void request(CommandDispatcherV24.Request command) {
    LinkV24 link = command.link();
    State state = link.policyState();
    if (state == null) {
      return;
    }
    AppliedPolicy current = policy.current();
    long epoch = current.epoch();
    synchronized (state) {
      if (epoch <= state.terms.peerEpoch()) {
        return;
      }
      long now = links.nanoTime();
      if (epoch == state.deliveredEpoch) {
        if (state.deliveries >= MAX_DELIVERIES || now - state.deliveredNanos < REPEAT.toNanos()) {
          return;
        }
        state.deliveries++;
      } else {
        state.deliveredEpoch = epoch;
        state.deliveries = 1;
      }
      state.deliveredNanos = now;
    }
    link.send(
        CommandV24.POLICY_ANSWER.type(),
        ServiceCodecV24.encodePolicyAnswer(current.signedPolicy()));
  }

  /** Runs as a task of the link: verifying and storing block this link only. */
  private void answer(CommandDispatcherV24.Request command) throws MalformedCryptoMessageException {
    LinkV24 link = command.link();
    State state = link.policyState();
    if (state == null) {
      return;
    }
    byte[] signedPolicy = ServiceCodecV24.decodePolicyAnswer(command.body());
    long requested;
    synchronized (state) {
      expire(state, links.nanoTime());
      requested = state.requested;
      state.judging = requested != 0;
    }
    if (requested == 0) {
      link.countSkipped();
      return;
    }
    PolicyResult result = policy.accept(signedPolicy);
    long own = policy.current().epoch();
    boolean penalty = atFault(result, requested);
    boolean request = false;
    synchronized (state) {
      state.requested = 0;
      state.judging = false;
      long now = links.nanoTime();
      if (penalty) {
        pause(state, now);
      } else if (unsuccessful(result.decision())
          // nothing came of it and nothing higher was announced: asking at once would repeat it
          || (state.peerEpoch > own && state.peerEpoch <= requested)) {
        pause(state, now);
      } else {
        request = requestDue(state, own, now);
      }
    }
    if (penalty) {
      logger.debug(
          "policy of epoch {} delivered for a request for epoch {}: {}",
          result.epoch(),
          requested,
          result.decision());
      links.penalizePolicy(link);
    } else if (request) {
      sendRequest(link);
    }
  }

  private static boolean unsuccessful(PolicyDecision decision) {
    return decision == PolicyDecision.NOT_STORED
        || decision == PolicyDecision.WRONG_ROOT
        || decision == PolicyDecision.TOO_LARGE;
  }

  /**
   * Whether the sender of an answer is to blame: its epoch never falls within a connection, and
   * what it delivers is well formed and signed.
   */
  private static boolean atFault(PolicyResult result, long requested) {
    PolicyDecision decision = result.decision();
    if (unsuccessful(decision) || decision == PolicyDecision.SUPERSEDED) {
      return false;
    }
    return decision == PolicyDecision.MALFORMED
        || decision == PolicyDecision.SIGNATURE_SHAPE
        || decision == PolicyDecision.BAD_SIGNATURE
        || result.epoch() < requested;
  }

  /** One round of the timer: deadlines, pauses and what a change of the policy asks for. */
  void tick(long now) {
    Change last = change;
    AppliedPolicy current = policy.current();
    boolean mayClose =
        last != null && (now - last.nanos() >= PUBLISH_WAIT.toNanos() || published.getAsBoolean());
    for (LinkV24 link : links.links()) {
      State state = link.policyState();
      if (state != null && link.isEstablished() && !link.isDuplicate()) {
        tick(link, state, current, last, mayClose, now);
      }
    }
  }

  private void tick(
      LinkV24 link, State state, AppliedPolicy current, Change last, boolean mayClose, long now) {
    boolean suiteAccepted = last == null || state.terms.suiteAcceptedBy(current);
    boolean accepted = suiteAccepted && (last == null || state.terms.bundleAcceptedBy(bundles));
    boolean request;
    String closing = null;
    synchronized (state) {
      request = requestDue(state, current.epoch(), now);
      if (accepted) {
        state.refusedEpoch = 0;
      } else if (mayClose
          // only the signature set: the other side may still be signing its new bundle
          && !(suiteAccepted
              && state.peerEpoch < current.epoch()
              && now - last.nanos() < PEER_WAIT.toNanos())) {
        // a further change that refuses the link spreads the closes anew
        if (state.refusedEpoch != current.epoch()) {
          state.refusedEpoch = current.epoch();
          state.closeAtNanos = now + between(CLOSE_EARLIEST, CLOSE_LATEST);
        } else if (now - state.closeAtNanos >= 0) {
          closing = "not accepted by the crypto policy";
        }
      }
      if (accepted && closing == null && renewalDue(link, state, current, last, now)) {
        closing = "renewed for the first suite of the crypto policy";
      }
    }
    if (closing != null) {
      link.close(closing);
    } else if (request) {
      sendRequest(link);
    }
  }

  /**
   * Whether the dialer closes this link to get the suite its policy now wants first. Only a link
   * with a hello epoch below the one in effect: one made with both sides on it is as it should be.
   * The delay counts from the change, for a link attached after it from then. Holds the lock of
   * {@code state}.
   */
  private boolean renewalDue(
      LinkV24 link, State state, AppliedPolicy current, Change last, long now) {
    long epoch = current.epoch();
    long ownHello = state.terms.ownEpoch();
    if (!state.attached
        || !link.isDialer()
        || link.isLightClient()
        || Math.min(ownHello, state.terms.peerEpoch()) >= epoch
        // the policy has changed and the listener has not run yet
        || (ownHello < epoch && (last == null || last.epoch() < epoch))) {
      return false;
    }
    if (state.renewEpoch != epoch) {
      state.renewEpoch = epoch;
      long from =
          last != null && last.nanos() - state.attachedNanos > 0
              ? last.nanos()
              : state.attachedNanos;
      state.renewAtNanos = from + between(RENEW_EARLIEST, RENEW_LATEST);
    }
    return now - state.renewAtNanos >= 0
        && state.peerEpoch >= epoch
        && !state.terms.isFirstCommonChoice(current)
        && countRenewal(link.node(), epoch);
  }

  /**
   * Counts one renewal of a link to this node, unless it has had {@link #MAX_RENEWALS} for this
   * epoch: a node whose hello keeps naming an old one must not have its links made anew for ever.
   */
  boolean countRenewal(Fingerprint node, long epoch) {
    synchronized (renewals) {
      if (renewalsEpoch != epoch) {
        renewalsEpoch = epoch;
        renewals.clear();
      }
      int done = renewals.getOrDefault(node, 0);
      if (done >= MAX_RENEWALS) {
        return false;
      }
      // identities cost nothing: whoever shows new ones must not end the renewals of all others
      if (done == 0 && renewals.size() >= MAX_RENEWED_NODES) {
        Iterator<Fingerprint> oldest = renewals.keySet().iterator();
        oldest.next();
        oldest.remove();
      }
      renewals.put(node, done + 1);
      return true;
    }
  }

  private static long between(Duration earliest, Duration latest) {
    long span = latest.minus(earliest).toMillis();
    return earliest.toNanos() + SecureRandoms.nextInt((int) span + 1) * 1_000_000L;
  }
}
