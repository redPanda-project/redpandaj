package im.redpanda.mailbox;

import im.redpanda.core.ServerContext;
import im.redpanda.dht.KadContent;
import im.redpanda.dht.KademliaSearchJob;
import im.redpanda.dht.StoredRecord;
import im.redpanda.identity.crypt.SecureRandoms;
import im.redpanda.ops.Job;
import im.redpanda.outbound.v1.OhNodeRecord;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * MS02b: resolves {@code oh_id → host node} via the DHT announce record (see {@link OhDht}).
 *
 * <p>Anti-profiling: the network search starts only after a randomized delay, so the timing of a
 * lookup does not directly correlate with the FlaschenpostPut that triggered it. The local store is
 * checked without delay (a local read leaks nothing). Records are fixed-size (padded), so the
 * answer size is uniform as well.
 *
 * <p>The key of a record contains the UTC date and hosts announce only about every half hour, so
 * for {@link #YESTERDAY_LOOKUP_MS} after midnight a search for today's record that gave nothing is
 * followed by one for yesterday's. That normally takes at most about 13 s in all, within {@link
 * OhResolveCoalescer#MAX_IN_FLIGHT_MS}.
 */
public class OhResolveJob extends KademliaSearchJob {

  private static final Logger logger = LogManager.getLogger();

  /** Upper bound for the randomized delay before the DHT search is issued. */
  static final long LOOKUP_DELAY_JITTER_MS = Duration.ofMillis(1500).toMillis();

  /**
   * How long after midnight UTC yesterday's record is searched as well: longer than the longest
   * period of {@link OhAnnounceJob} plus its stagger.
   */
  static final long YESTERDAY_LOOKUP_MS = Duration.ofHours(1).toMillis();

  private static final long DAY_MS = Duration.ofDays(1).toMillis();

  private final OhId ohId;
  private final LongSupplier clock;
  private final Consumer<OhNodeRecord> onResolved;
  private final Runnable onFailed;
  private boolean callbackFired = false;

  OhResolveJob(
      ServerContext serverContext,
      OhId ohId,
      Consumer<OhNodeRecord> onResolved,
      Runnable onFailed) {
    this(serverContext, ohId, System::currentTimeMillis, onResolved, onFailed);
  }

  private OhResolveJob(
      ServerContext serverContext,
      OhId ohId,
      LongSupplier clock,
      Consumer<OhNodeRecord> onResolved,
      Runnable onFailed) {
    this(
        serverContext,
        ohId,
        clock,
        onResolved,
        onFailed,
        announcement(serverContext, ohId, clock.getAsLong()));
  }

  private OhResolveJob(
      ServerContext serverContext,
      OhId ohId,
      LongSupplier clock,
      Consumer<OhNodeRecord> onResolved,
      Runnable onFailed,
      StoredRecord.Key announcement) {
    super(serverContext, announcement.location(), announcement.signer());
    this.ohId = ohId;
    this.clock = clock;
    this.onResolved = onResolved;
    this.onFailed = onFailed;
  }

  /**
   * What the announcement of {@code ohId} is stored and searched by at {@code now}.
   *
   * @throws IllegalStateException on protocol 24 without a crypto registry
   */
  private static StoredRecord.Key announcement(ServerContext serverContext, OhId ohId, long now) {
    if (!serverContext.isProtocol24()) {
      return StoredRecord.Key.of(OhDht.announceKademliaId(ohId, now), null);
    }
    if (serverContext.getSuiteRegistry() == null) {
      throw new IllegalStateException("no crypto registry");
    }
    return OhDht.announceKey(serverContext.getSuiteRegistry(), ohId, now);
  }

  /**
   * The announcement of {@code ohId} of the day of {@code day} this node holds itself, or {@code
   * null}.
   */
  private static OhNodeRecord held(ServerContext serverContext, OhId ohId, long day, long now) {
    StoredRecord.Key key = announcement(serverContext, ohId, day);
    if (key.signerId() == null) {
      KadContent local = serverContext.getKadStoreManager().get(key.location());
      return local == null ? null : OhDht.extractValidRecord(List.of(local), ohId, now);
    }
    StoredRecord local = serverContext.getKadStoreManager().get(key.location(), key.signer());
    return local == null ? null : OhDht.readRecord(local, ohId, now);
  }

  /**
   * Resolves the host node for {@code ohId}: local KadStore first (no delay), then a host resolved
   * within the last {@link OhResolveCoalescer#RESULT_TTL_MS}, then a randomized delayed DHT search
   * — one per OH at a time: callers arriving while it runs attach to it (T162, see {@link
   * OhResolveCoalescer}). Exactly one of the callbacks fires.
   */
  public static void resolve(
      ServerContext serverContext,
      OhId ohId,
      Consumer<OhNodeRecord> onResolved,
      Runnable onFailed) {
    resolve(serverContext, ohId, System::currentTimeMillis, onResolved, onFailed);
  }

  /**
   * Like {@link #resolve(ServerContext, OhId, Consumer, Runnable)} by the time of {@code clock}.
   */
  static void resolve(
      ServerContext serverContext,
      OhId ohId,
      LongSupplier clock,
      Consumer<OhNodeRecord> onResolved,
      Runnable onFailed) {
    long now = clock.getAsLong();
    if (serverContext.isProtocol24() && serverContext.getSuiteRegistry() == null) {
      onFailed.run();
      return;
    }
    OhNodeRecord local = held(serverContext, ohId, now, now);
    if (local != null) {
      onResolved.accept(local);
      return;
    }

    OhResolveCoalescer coalescer = serverContext.getOhResolveCoalescer();
    OhNodeRecord cached = coalescer.cached(ohId, now);
    if (cached != null) {
      onResolved.accept(cached);
      return;
    }
    OhResolveCoalescer.Joined joined =
        coalescer.join(ohId, new OhResolveCoalescer.Waiter(onResolved, onFailed), now);
    if (!joined.mustStart()) {
      return; // attached to the lookup in flight, or rejected (onFailed already ran)
    }
    OhResolveCoalescer.Lookup lookup = joined.lookup();
    try {
      new DelayedSearchJob(
              serverContext,
              ohId,
              clock,
              record -> coalescer.complete(ohId, lookup, record, clock.getAsLong()),
              () -> coalescer.complete(ohId, lookup, null, clock.getAsLong()))
          .start();
    } catch (RuntimeException e) {
      // scheduling failed (e.g. executor shutting down): fail every attached caller now instead of
      // leaving them to the in-flight timeout
      logger.debug("could not schedule OH lookup for {}: {}", ohId, e.getMessage());
      coalescer.complete(ohId, lookup, null, clock.getAsLong());
    }
  }

  /**
   * After the search for today's record gave nothing: yesterday's, held here or searched. Today's
   * comes first, as it is the newer one.
   */
  private static void resolveYesterday(
      ServerContext serverContext,
      OhId ohId,
      long yesterday,
      LongSupplier clock,
      Consumer<OhNodeRecord> onResolved,
      Runnable onFailed) {
    try {
      OhNodeRecord local = held(serverContext, ohId, yesterday, clock.getAsLong());
      if (local != null) {
        onResolved.accept(local);
        return;
      }
      // the date of the key is yesterday's, the age of an answer is checked by the clock
      StoredRecord.Key key = announcement(serverContext, ohId, yesterday);
      new OhResolveJob(serverContext, ohId, clock, onResolved, onFailed, key).start();
    } catch (RuntimeException e) {
      logger.debug("could not look up yesterday's record of {}: {}", ohId, e.getMessage());
      onFailed.run();
    }
  }

  @Override
  protected ArrayList<KadContent> success() {
    ArrayList<KadContent> contents = super.success();
    long now = clock.getAsLong();
    OhNodeRecord record =
        serverContext.isProtocol24()
            ? found().map(answer -> OhDht.readRecord(answer, ohId, now)).orElse(null)
            : OhDht.extractValidRecord(contents, ohId, now);
    if (record != null) {
      fireResolved(record);
    } else {
      fireFailed();
    }
    return contents;
  }

  @Override
  protected void fail() {
    fireFailed();
  }

  /**
   * T162: every forwarded deposit resolves its OH, and a reverse-garlic reply and the R-ACK of the
   * message it answers target the same OH at the same exit node milliseconds apart. Rejecting the
   * second lookup on the anti-loop blacklist dropped the reply after the parked retry hit the same
   * entry (HANDLE_EXPIRED after 15–35 s). Origin lookups are never part of a search loop.
   *
   * <p>Still needed next to the coalescing in {@link #resolve}: concurrent lookups are merged
   * there, but a lookup that starts after the previous one for the same key ended — the T32 retry
   * 15 s after a failed lookup (failures are not cached), or any lookup while a peer-triggered
   * search ({@code KademliaSearchJobAnswerPeer}) holds the key — would otherwise still be rejected
   * inside the 30 s window.
   */
  @Override
  protected boolean rejectsBlacklistedKey() {
    return false;
  }

  /**
   * Review K2: every ending of this job reports back. {@code Job.run} calls {@code done()} when
   * {@code init()} throws, {@code handleWorkFailure} when {@code work()} throws, the 60 s limit
   * calls it too — none of them runs {@link #fail()}. Without a callback the coalesced callers (and
   * their deposit payloads) would wait until the entry is replaced. A regular ending has already
   * fired one of the callbacks, so this is a no-op then.
   */
  @Override
  public void done() {
    try {
      super.done();
    } finally {
      fireFailed();
    }
  }

  private synchronized void fireResolved(OhNodeRecord record) {
    if (!callbackFired) {
      callbackFired = true;
      onResolved.accept(record);
    }
  }

  private synchronized void fireFailed() {
    if (!callbackFired) {
      callbackFired = true;
      onFailed.run();
    }
  }

  /** One-shot job adding the randomized anti-profiling delay before the actual DHT search. */
  static class DelayedSearchJob extends Job {

    private final OhId ohId;
    private final LongSupplier clock;
    private final Consumer<OhNodeRecord> onResolved;
    private final Runnable onFailed;

    DelayedSearchJob(
        ServerContext serverContext,
        OhId ohId,
        LongSupplier clock,
        Consumer<OhNodeRecord> onResolved,
        Runnable onFailed) {
      // delay sampled uniformly from [0, LOOKUP_DELAY_JITTER_MS]
      super(serverContext, SecureRandoms.nextLong(LOOKUP_DELAY_JITTER_MS + 1), false, true);
      this.ohId = ohId;
      this.clock = clock;
      this.onResolved = onResolved;
      this.onFailed = onFailed;
    }

    @Override
    public void init() {
      // no setup needed
    }

    @Override
    public void work() {
      try {
        long now = clock.getAsLong();
        Runnable nothingToday =
            Math.floorMod(now, DAY_MS) < YESTERDAY_LOOKUP_MS
                ? () ->
                    resolveYesterday(serverContext, ohId, now - DAY_MS, clock, onResolved, onFailed)
                : onFailed;
        new OhResolveJob(serverContext, ohId, clock, onResolved, nothingToday).start();
        logger.debug("started delayed OH resolve search");
      } catch (RuntimeException e) {
        // the search could not be started: report it instead of leaving the callers waiting (K2)
        logger.debug("could not start OH resolve search for {}: {}", ohId, e.getMessage());
        onFailed.run();
      } finally {
        done();
      }
    }
  }
}
