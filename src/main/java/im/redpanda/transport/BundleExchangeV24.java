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
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * Key bundles over the links of a node: handing them out and asking for them (the comments of
 * {@code KeyBundleRequest} and {@code KeyBundleAnswer} in {@code crypto.proto}).
 *
 * <p><b>Answering.</b> Every well-formed request gets one answer, with the node's own bundle or the
 * one {@link BundleVerifier#peek} has. A connection gets at most the registry's number of bundles a
 * day, and a source address {@link #SOURCE_BURST} at once and then one a second; above that the
 * answer is empty.
 *
 * <p><b>Asking.</b> {@link #fetch} asks the node itself if it has a link, then up to {@link
 * #OTHERS} other nodes, one after the other. One request is open per fingerprint and at most {@link
 * #MAX_OPEN} per link. An answer counts only on the link that was asked, and is verified on a task
 * of that link. A link that has delivered {@link #MAX_FAILED} bundles with a bad signature within a
 * day is not asked any more.
 *
 * <p><b>Hints.</b> A peer list that names a higher {@code seq} than the highest one known of an
 * identity makes the node ask for it ({@link #hinted}). The identity itself is asked at once, and
 * nobody else, at most once in {@link #SELF_REFETCH} per connection; on the word of others it is
 * once in {@link #REFETCH} per identity and sender of the hint. A timely answer of the sender
 * itself that contradicts its hint, empty or older, counts against it: after {@link
 * #MAX_UNCONFIRMED} in a row within a day its hints are ignored on that connection. A source
 * address has at most {@link #UNBORNE_PER_SOURCE} searches a day on hints that no bundle bears out,
 * over all its connections. A connection carries at most {@link #HINT_REQUESTS} requests a day that
 * hints have set off.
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

  /** How long until the bundle of one identity is fetched again on the word of others. */
  static final Duration REFETCH = Duration.ofMinutes(10);

  /** How long until a connection is asked again on the word of the node itself. */
  static final Duration SELF_REFETCH = Duration.ofMinutes(1);

  /** Hints of one sender in a row that it has contradicted; also its hints open at once. */
  static final int MAX_UNCONFIRMED = 3;

  /** Searches within a day on hints of one source that no bundle bears out, open ones too. */
  static final int UNBORNE_PER_SOURCE = 16;

  /** Requests on one connection within a day that hints have set off. */
  static final int HINT_REQUESTS = 64;

  /** Bundles with a bad signature one connection may deliver within a day. */
  static final int MAX_FAILED = 3;

  private static final int REMEMBERED = 1024;

  private static final int SOURCES = 4096;

  private static final long DAY_NANOS = Duration.ofDays(1).toNanos();

  private static final byte[] NONE = new byte[0];

  /** What one link has been handed, has been asked and has hinted. Guarded by the exchange. */
  static final class State {
    long establishedNanos;
    long day;
    int delivered;
    int hintRequests;
    int failed;
    int unconfirmed;
    int pending;
    boolean selfAsked;
    long selfAskedNanos;
    private final Map<Fingerprint, Fetch> open = new HashMap<>();
  }

  private static final class Fetch {
    private final Fingerprint fingerprint;

    /** Only a bundle with a higher {@code seq} ends the search. */
    private final long above;

    private final ArrayDeque<LinkV24> next;
    private final Set<LinkV24> tried = new HashSet<>();

    /** Only hints have asked for it so far. */
    private boolean hint;

    /** The link whose hint has started the search, or null, and the {@code seq} it has named. */
    private LinkV24 hinter;

    private long hinted;

    /** A verified bundle that does not end the search. */
    private volatile VerifiedBundle seen;

    private final CompletableFuture<Optional<VerifiedBundle>> result = new CompletableFuture<>();

    /** The link the open request is on. */
    private LinkV24 asked;

    private long askedNanos;

    Fetch(Fingerprint fingerprint, long above, boolean hint, List<LinkV24> candidates) {
      this.fingerprint = fingerprint;
      this.above = above;
      this.hint = hint;
      this.next = new ArrayDeque<>(candidates);
    }
  }

  private final LinksV24 links;
  private final BundleVerifier bundles;
  private final SourceRateLimiter sources;
  private final Map<Fingerprint, Fetch> fetches = new HashMap<>();
  private boolean stopped;

  /** A hint of one node about another. */
  private record Hint(Fingerprint identity, Fingerprint sender) {}

  /** The searches of one source that count, since when. Guarded by the exchange. */
  private static final class Unborne {
    private long sinceNanos;
    private int count;
  }

  /** Per source of hints, the oldest first out. */
  private final Map<InetAddress, Unborne> unborne =
      new LinkedHashMap<>() {
        @Override
        protected boolean removeEldestEntry(Map.Entry<InetAddress, Unborne> eldest) {
          return size() > SOURCES;
        }
      };

  /** The last fetch on the word of others per identity and sender, the oldest first out. */
  private final Map<Hint, Long> hintedNanos =
      new LinkedHashMap<>() {
        @Override
        protected boolean removeEldestEntry(Map.Entry<Hint, Long> eldest) {
          return size() > REMEMBERED;
        }
      };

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
        .or(() -> bundles.peek(fingerprint))
        .map(VerifiedBundle::signedBundle)
        .orElse(NONE);
  }

  private static InetAddress addressOf(LinkV24 link) {
    return link.address() != null ? link.address() : link.channel().socket().getInetAddress();
  }

  /** Counts one delivered bundle, unless the link or its source has had its share. */
  private boolean allowed(LinkV24 link) {
    InetAddress source = addressOf(link);
    State state = link.bundleState();
    synchronized (this) {
      roll(state);
      if (state.delivered >= BundleFetchLimits.STANDARD.bundlesPerConnectionAndDay()
          || source == null
          || !sources.tryAcquire(source)) {
        return false;
      }
      state.delivered++;
      return true;
    }
  }

  /** Starts the next day of a link's limits. Holds the lock of this object. */
  private void roll(State state) {
    long day = (links.nanoTime() - state.establishedNanos) / DAY_NANOS;
    if (day != state.day) {
      state.day = day;
      state.delivered = 0;
      state.hintRequests = 0;
      state.failed = 0;
      state.unconfirmed = 0;
    }
  }

  // ---------------------------------------------------------------------------------------------
  // asking

  /** The {@code seq} of the bundle this node can hand out for this identity. */
  Optional<Long> heldSeq(Fingerprint fingerprint) {
    return bundles.peek(fingerprint).map(bundle -> bundle.content().seq());
  }

  /**
   * Asks the linked nodes for the bundle of this identity. A second call while the first one is
   * open gets the same result. Empty if nobody had it.
   */
  CompletableFuture<Optional<VerifiedBundle>> fetch(Fingerprint fingerprint) {
    List<LinkV24> candidates = candidates(fingerprint, null);
    Fetch fetch;
    LinkV24 first;
    synchronized (this) {
      if (stopped) {
        return CompletableFuture.completedFuture(Optional.empty());
      }
      Fetch open = fetches.get(fingerprint);
      if (open != null) {
        if (open.hint) {
          // a search on a hint may have left nodes out
          open.hint = false;
          candidates.stream()
              .filter(link -> !open.tried.contains(link) && !open.next.contains(link))
              .forEach(open.next::add);
        }
        return open.result;
      }
      fetch = new Fetch(fingerprint, 0, false, candidates);
      fetches.put(fingerprint, fetch);
      first = advance(fetch);
    }
    proceed(fetch, first);
    return fetch.result;
  }

  /**
   * A peer list on the link {@code from} has named this {@code seq} for an identity. Identities of
   * which nothing is known are left alone.
   */
  void hinted(LinkV24 from, Fingerprint fingerprint, long seq) {
    long known = bundles.knownSeq(fingerprint);
    if (known == 0 || seq <= known) {
      return;
    }
    boolean itself = fingerprint.equals(from.node());
    List<LinkV24> candidates = itself ? List.of(from) : candidates(fingerprint, from);
    State sender = from.bundleState();
    InetAddress address = addressOf(from);
    if (address == null) {
      return;
    }
    Hint hint = new Hint(fingerprint, from.node());
    Fetch fetch;
    LinkV24 first;
    Unborne source;
    long window;
    synchronized (this) {
      long now = links.nanoTime();
      roll(sender);
      source = unborneOf(AddressBookV24.sourceOf(address), now);
      window = source.sinceNanos;
      if (stopped
          || source.count >= UNBORNE_PER_SOURCE
          || sender.unconfirmed + sender.pending >= MAX_UNCONFIRMED
          || fetches.containsKey(fingerprint)) {
        return;
      }
      if (itself) {
        if (sender.selfAsked && now - sender.selfAskedNanos < SELF_REFETCH.toNanos()) {
          return;
        }
      } else {
        Long last = hintedNanos.get(hint);
        if (last != null && now - last < REFETCH.toNanos()) {
          return;
        }
      }
      fetch = new Fetch(fingerprint, known, true, candidates);
      fetch.hinter = from;
      fetch.hinted = seq;
      fetches.put(fingerprint, fetch);
      first = advance(fetch);
      // only a request that is sent counts: without a link to ask, the next list tries again
      if (first == null) {
        return;
      }
      sender.pending++;
      source.count++;
      if (itself) {
        sender.selfAsked = true;
        sender.selfAskedNanos = now;
      } else {
        // removed first, so that it becomes the youngest
        hintedNanos.remove(hint);
        hintedNanos.put(hint, now);
      }
    }
    fetch.result.thenAccept(found -> judge(sender, source, window, found, seq));
    proceed(fetch, first);
  }

  /** Holds the lock of this object. */
  private Unborne unborneOf(InetAddress address, long now) {
    Unborne source = unborne.get(address);
    if (source == null || now - source.sinceNanos >= DAY_NANOS) {
      source = new Unborne();
      source.sinceNanos = now;
      unborne.put(address, source);
    }
    return source;
  }

  /** A search on a hint has ended: one that is borne out costs its sender nothing. */
  private synchronized void judge(
      State sender, Unborne source, long window, Optional<VerifiedBundle> found, long hinted) {
    sender.pending--;
    if (found.filter(bundle -> bundle.content().seq() >= hinted).isPresent()) {
      sender.unconfirmed = 0;
      if (source.sinceNanos == window) {
        source.count--;
      }
    }
  }

  /** The node on this link has answered that it has no bundle, or an older one. */
  private synchronized void contradicted(Fetch fetch, LinkV24 link) {
    if (link == fetch.hinter) {
      link.bundleState().unconfirmed++;
    }
  }

  /**
   * The node itself if it has a link, then {@code preferred} and others, {@link #OTHERS} in all.
   */
  private List<LinkV24> candidates(Fingerprint fingerprint, LinkV24 preferred) {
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
    int wanted = candidates.size() + OTHERS;
    if (preferred != null && !fingerprint.equals(preferred.node())) {
      nodes.remove(preferred.node());
      candidates.add(preferred);
    }
    List<LinkV24> others = new ArrayList<>(nodes.values());
    while (candidates.size() < wanted && !others.isEmpty()) {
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
      State state = link.bundleState();
      roll(state);
      if (link.isEstablished()
          && state.open.size() < MAX_OPEN
          && state.failed < MAX_FAILED
          && !(fetch.hint && state.hintRequests >= HINT_REQUESTS)) {
        state.hintRequests += fetch.hint ? 1 : 0;
        state.open.put(fetch.fingerprint, fetch);
        fetch.tried.add(link);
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
      fetch.result.complete(Optional.ofNullable(fetch.seen));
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
    boolean trusted;
    synchronized (this) {
      roll(link.bundleState());
      trusted = link.bundleState().failed < MAX_FAILED;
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
      if (trusted) {
        found = verified(fetch, link, answer.signedBundle());
      }
    } finally {
      conclude(fetch, found);
    }
  }

  private Optional<VerifiedBundle> verified(Fetch fetch, LinkV24 link, byte[] signedBundle) {
    if (signedBundle.length == 0) {
      contradicted(fetch, link);
      return Optional.empty();
    }
    try {
      VerifiedBundle bundle = bundles.verify(signedBundle, fetch.fingerprint);
      if (bundle.content().seq() < fetch.hinted) {
        contradicted(fetch, link);
      }
      if (bundle.content().seq() > fetch.above) {
        return Optional.of(bundle);
      }
      fetch.seen = bundle;
      return Optional.empty();
    } catch (BundleException e) {
      if (e.reason() == BundleException.Reason.SEQ_NOT_HIGHER) {
        contradicted(fetch, link);
      }
      // the one rejection that has cost a full verification
      if (e.reason() == BundleException.Reason.ANCHOR_SIGNATURE) {
        synchronized (this) {
          link.bundleState().failed++;
        }
      }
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

  /** Ends every open search; later ones find nothing. */
  void stop() {
    List<Fetch> open;
    synchronized (this) {
      stopped = true;
      open = List.copyOf(fetches.values());
      fetches.clear();
    }
    open.forEach(fetch -> fetch.result.complete(Optional.ofNullable(fetch.seen)));
  }

  /** Searches that are open. */
  synchronized int openFetches() {
    return fetches.size();
  }
}
