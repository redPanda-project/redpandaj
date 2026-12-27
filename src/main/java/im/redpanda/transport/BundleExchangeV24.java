package im.redpanda.transport;

import im.redpanda.crypto.identity.BundleException;
import im.redpanda.crypto.identity.BundleVerifier;
import im.redpanda.crypto.identity.Fingerprint;
import im.redpanda.crypto.identity.IdentitySpeaker;
import im.redpanda.crypto.identity.VerifiedBundle;
import im.redpanda.crypto.proto.KeyBundleAnswer;
import im.redpanda.crypto.proto.KeyBundleRequest;
import im.redpanda.crypto.proto.MalformedCryptoMessageException;
import im.redpanda.crypto.suite.BundleFetchLimits;
import im.redpanda.identity.crypt.SecureRandoms;
import im.redpanda.ops.SourceRateLimiter;
import im.redpanda.transport.v24.BundleCodecV24;
import im.redpanda.transport.v24.CommandV24;
import java.net.InetAddress;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * Key bundles over the links of a node: handing them out and asking for them (the comments of
 * {@code KeyBundleRequest} and {@code KeyBundleAnswer} in {@code crypto.proto}).
 *
 * <p><b>Answering.</b> Every well-formed request gets one answer, with the node's own bundle or the
 * one {@link BundleVerifier#find} has. A connection gets at most the registry's number of bundles a
 * day, and a source address {@link #SOURCE_BURST} at once and then one a second; above that the
 * answer is empty.
 *
 * <p><b>Asking.</b> {@link #fetch} asks the node itself if it has a link, then up to {@link
 * #OTHERS} other nodes, one after the other. One request is open per fingerprint and at most {@link
 * #MAX_OPEN} per link. An answer counts only on the link that was asked, and is verified on a task
 * of that link.
 *
 * <p>All times come from the clock of the links. The state is guarded by this object; nothing is
 * sent, verified or completed under it.
 */
final class BundleExchangeV24 {

  private static final Logger logger = LogManager.getLogger();

  static final Duration ANSWER_DEADLINE = Duration.ofSeconds(10);

  /** Requests open on one link. */
  static final int MAX_OPEN = 4;

  /** Nodes asked besides the one the bundle is of. */
  static final int OTHERS = 2;

  static final int SOURCE_BURST = 256;

  private static final int SOURCES = 4096;

  private static final long DAY_NANOS = Duration.ofDays(1).toNanos();

  private static final byte[] NONE = new byte[0];

  /** What one link has been handed and has been asked. Guarded by the exchange. */
  static final class State {
    private long establishedNanos;
    private long day;
    private int delivered;
    private final Map<Fingerprint, Fetch> open = new HashMap<>();
  }

  private static final class Fetch {
    private final Fingerprint fingerprint;

    /** Only a bundle with a higher {@code seq} ends the search. */
    private final long above;

    private final ArrayDeque<LinkV24> next;
    private final CompletableFuture<Optional<VerifiedBundle>> result = new CompletableFuture<>();

    /** Whether there was a link to send the first request on. */
    private boolean sent;

    /** The link the open request is on. */
    private LinkV24 asked;

    private long askedNanos;

    Fetch(Fingerprint fingerprint, long above, List<LinkV24> candidates) {
      this.fingerprint = fingerprint;
      this.above = above;
      this.next = new ArrayDeque<>(candidates);
    }
  }

  private final LinksV24 links;
  private final BundleVerifier bundles;
  private final SourceRateLimiter sources;
  private final Map<Fingerprint, Fetch> fetches = new HashMap<>();

  BundleExchangeV24(LinksV24 links, BundleVerifier bundles) {
    this.links = links;
    this.bundles = bundles;
    this.sources = new SourceRateLimiter(SOURCE_BURST, 1, SOURCES, links::nanoTime);
  }

  void register(CommandDispatcherV24 commands) {
    commands.register(
        CommandV24.KEY_BUNDLE_REQUEST, KeyBundleRequest.getDefaultInstance(), this::request);
    commands.register(
        CommandV24.KEY_BUNDLE_ANSWER, KeyBundleAnswer.getDefaultInstance(), this::answer);
  }

  /** The link takes services now: its first day starts. */
  synchronized void attached(LinkV24 link) {
    link.bundleState().establishedNanos = links.nanoTime();
  }

  // ---------------------------------------------------------------------------------------------
  // answering

  private void request(CommandDispatcherV24.Request command)
      throws MalformedCryptoMessageException {
    Fingerprint fingerprint = BundleCodecV24.decodeRequest(command.body());
    LinkV24 link = command.link();
    byte[] bundle = bundleOf(fingerprint);
    byte[] body = BundleCodecV24.encodeAnswer(fingerprint, bundle);
    if (bundle.length > 0
        && !(link.fits(CommandV24.KEY_BUNDLE_ANSWER.type(), body.length) && allowed(link))) {
      body = BundleCodecV24.encodeAnswer(fingerprint, NONE);
    }
    link.send(CommandV24.KEY_BUNDLE_ANSWER.type(), body);
  }

  private byte[] bundleOf(Fingerprint fingerprint) {
    Optional<IdentitySpeaker> own =
        links.speaker().filter(speaker -> speaker.fingerprint().equals(fingerprint));
    return own.map(IdentitySpeaker::bundle)
        .or(() -> bundles.find(fingerprint))
        .map(VerifiedBundle::signedBundle)
        .orElse(NONE);
  }

  /** Counts one delivered bundle, unless the link or its source has had its share. */
  private boolean allowed(LinkV24 link) {
    InetAddress source =
        link.address() != null ? link.address() : link.channel().socket().getInetAddress();
    State state = link.bundleState();
    synchronized (this) {
      long day = (links.nanoTime() - state.establishedNanos) / DAY_NANOS;
      if (day != state.day) {
        state.day = day;
        state.delivered = 0;
      }
      if (state.delivered >= BundleFetchLimits.STANDARD.bundlesPerConnectionAndDay()
          || source == null
          || !sources.tryAcquire(source)) {
        return false;
      }
      state.delivered++;
      return true;
    }
  }

  // ---------------------------------------------------------------------------------------------
  // asking

  /**
   * Asks the linked nodes for the bundle of this identity. A second call while the first one is
   * open gets the same result. Empty if nobody had it.
   */
  CompletableFuture<Optional<VerifiedBundle>> fetch(Fingerprint fingerprint) {
    return start(fingerprint, 0).result;
  }

  /**
   * Asks for a bundle of this identity with a {@code seq} above the one held.
   *
   * @return false if no request was sent: one is open already or there is nobody to ask
   */
  boolean refresh(Fingerprint fingerprint, long above) {
    synchronized (this) {
      if (fetches.containsKey(fingerprint)) {
        return false;
      }
    }
    // not whether it is still open: the answer may have arrived already
    return start(fingerprint, above).sent;
  }

  private Fetch start(Fingerprint fingerprint, long above) {
    List<LinkV24> candidates = candidates(fingerprint);
    Fetch fetch;
    LinkV24 first;
    synchronized (this) {
      Fetch open = fetches.get(fingerprint);
      if (open != null) {
        return open;
      }
      fetch = new Fetch(fingerprint, above, candidates);
      fetches.put(fingerprint, fetch);
      first = advance(fetch);
      fetch.sent = first != null;
    }
    proceed(fetch, first);
    return fetch;
  }

  /** The node itself if it has a link, then some others. */
  private List<LinkV24> candidates(Fingerprint fingerprint) {
    Map<Fingerprint, LinkV24> nodes = new HashMap<>();
    for (LinkV24 link : links.links()) {
      if (link.isEstablished() && !link.isDuplicate() && !link.isLightClient()) {
        ServicePeerV24 peer = link.servicePeer();
        LinkV24 carrying = peer == null ? null : peer.carried();
        if (carrying != null) {
          nodes.put(link.node(), carrying);
        }
      }
    }
    List<LinkV24> candidates = new ArrayList<>(OTHERS + 1);
    LinkV24 itself = nodes.remove(fingerprint);
    if (itself != null) {
      candidates.add(itself);
    }
    List<LinkV24> others = new ArrayList<>(nodes.values());
    for (int i = 0; i < OTHERS && !others.isEmpty(); i++) {
      candidates.add(others.remove(SecureRandoms.nextInt(others.size())));
    }
    return candidates;
  }

  /**
   * Opens the next request of a search. Holds the lock of this object.
   *
   * @return the link to send it on, or null if there is none left and the search has ended
   */
  private LinkV24 advance(Fetch fetch) {
    while (!fetch.next.isEmpty()) {
      LinkV24 link = fetch.next.poll();
      Map<Fingerprint, Fetch> open = link.bundleState().open;
      if (link.isEstablished() && open.size() < MAX_OPEN) {
        open.put(fetch.fingerprint, fetch);
        fetch.asked = link;
        fetch.askedNanos = links.nanoTime();
        return link;
      }
    }
    fetch.asked = null;
    fetches.remove(fetch.fingerprint, fetch);
    return null;
  }

  private static void proceed(Fetch fetch, LinkV24 link) {
    if (link == null) {
      fetch.result.complete(Optional.empty());
    } else {
      // a link that does not take it closes, and the timer moves on
      link.send(
          CommandV24.KEY_BUNDLE_REQUEST.type(), BundleCodecV24.encodeRequest(fetch.fingerprint));
    }
  }

  private static boolean isPastDeadline(Fetch fetch, long now) {
    return now - fetch.askedNanos >= ANSWER_DEADLINE.toNanos();
  }

  /** Runs as a task of the link: verifying blocks this link only. */
  private void answer(CommandDispatcherV24.Request command) throws MalformedCryptoMessageException {
    BundleCodecV24.Answer answer = BundleCodecV24.decodeAnswer(command.body());
    LinkV24 link = command.link();
    Fetch fetch;
    synchronized (this) {
      fetch = link.bundleState().open.get(answer.fingerprint());
      if (fetch != null && isPastDeadline(fetch, links.nanoTime())) {
        fetch = null;
      }
      if (fetch != null) {
        link.bundleState().open.remove(fetch.fingerprint);
        // the timer leaves a search without an asked link alone
        fetch.asked = null;
      }
    }
    if (fetch == null) {
      link.countSkipped();
      return;
    }
    Optional<VerifiedBundle> found = Optional.empty();
    try {
      found = verified(fetch, answer.signedBundle());
    } finally {
      conclude(fetch, found);
    }
  }

  private Optional<VerifiedBundle> verified(Fetch fetch, byte[] signedBundle) {
    if (signedBundle.length == 0) {
      return Optional.empty();
    }
    try {
      VerifiedBundle bundle = bundles.verify(signedBundle, fetch.fingerprint);
      return bundle.content().seq() > fetch.above ? Optional.of(bundle) : Optional.empty();
    } catch (BundleException e) {
      logger.debug("bundle of {} not taken: {}", fetch.fingerprint, e.reason());
      return Optional.empty();
    }
  }

  private void conclude(Fetch fetch, Optional<VerifiedBundle> found) {
    LinkV24 next = null;
    synchronized (this) {
      if (found.isPresent()) {
        fetches.remove(fetch.fingerprint, fetch);
      } else {
        next = advance(fetch);
      }
    }
    if (found.isPresent()) {
      fetch.result.complete(found);
    } else {
      proceed(fetch, next);
    }
  }

  /** One round of the timer: requests past their deadline or on a closed link move on. */
  void tick(long now) {
    Map<Fetch, LinkV24> moved = new HashMap<>();
    synchronized (this) {
      for (Fetch fetch : List.copyOf(fetches.values())) {
        LinkV24 asked = fetch.asked;
        if (asked != null && (!asked.isEstablished() || isPastDeadline(fetch, now))) {
          asked.bundleState().open.remove(fetch.fingerprint, fetch);
          moved.put(fetch, advance(fetch));
        }
      }
    }
    moved.forEach(BundleExchangeV24::proceed);
  }

  /** Searches that are open. */
  synchronized int openFetches() {
    return fetches.size();
  }
}
