package im.redpanda.core;

import im.redpanda.crypto.identity.BundleVerifier;
import im.redpanda.crypto.identity.OwnIdentity;
import im.redpanda.crypto.identity.UnixClock;
import im.redpanda.ops.Job;
import im.redpanda.ops.JobScheduler;
import im.redpanda.ops.Settings;
import java.io.File;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.security.GeneralSecurityException;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import lombok.extern.slf4j.Slf4j;

/**
 * Wires the node's own identity anchor and key bundle into the start of the node, behind the
 * protocol 24 switch. With the switch off it does nothing at all. With a crypto policy the bundle
 * follows it, and the verified bundles of other nodes are kept on disk.
 */
@Slf4j
public final class OwnIdentityStartup {

  private static final long REFRESH_INTERVAL_MILLIS = 60L * 1000L;

  private static final long CACHE_SAVE_INTERVAL_MILLIS = 5L * 60L * 1000L;

  /** How many ticks apart the attempts are while refreshing keeps failing: one hour. */
  private static final int TICKS_BETWEEN_RETRIES = 60;

  /** How many bundles can be signed on consecutive ticks. */
  private static final int SIGNATURE_BURST = 4;

  /** After how many ticks one more bundle may be signed: one hour. */
  private static final int TICKS_PER_SIGNATURE = 60;

  /** When a run woken by a policy change is repeated after it has failed. */
  private static final long[] RETRY_DELAYS_MILLIS = {5_000, 30_000, 120_000};

  /** How long apart such a run is repeated after that, until it succeeds. */
  private static final long LATE_RETRY_DELAY_MILLIS = 10L * 60L * 1000L;

  /** The same while the node has no key bundle. */
  private static final long NO_BUNDLE_RETRY_DELAY_MILLIS = 5L * 60L * 1000L;

  private OwnIdentityStartup() {}

  public static void start(ServerContext serverContext) {
    start(
        serverContext,
        new File(Settings.SAVE_DIR),
        () -> System.currentTimeMillis() / 1000,
        Job::start);
  }

  /**
   * @param executor starts the refresh job; the job never runs on the caller's thread
   */
  static void start(
      ServerContext serverContext, File directory, UnixClock clock, Consumer<Job> executor) {
    start(serverContext, directory, clock, executor, JobScheduler::runLater);
  }

  /** As above, with what runs the refresh job later replaced in the tests. */
  static void start(
      ServerContext serverContext,
      File directory,
      UnixClock clock,
      Consumer<Job> executor,
      Later later) {
    if (!serverContext.isProtocol24()) {
      return;
    }
    IdentityAnchorFile file = new IdentityAnchorFile(directory, serverContext.getPort());
    NodePolicy policy = serverContext.getNodePolicy();
    OwnIdentity identity =
        OwnIdentity.forNode(
            clock, file, policy == null ? null : () -> policy.current().bundleDemand());
    serverContext.setOwnIdentity(identity);
    log.info("protocol 24 switch on: maintaining the identity anchor in {}", file.file());
    if (Files.notExists(file.file().toPath(), LinkOption.NOFOLLOW_LINKS)) {
      log.warn("no identity anchor at {}: a new identity will be created", file.file());
    }
    BundleVerifier verifier = serverContext.getBundleVerifier();
    BundleCacheKeeper cache =
        verifier == null
            ? null
            : new BundleCacheKeeper(
                verifier, new KeyBundleCacheFile(directory, serverContext.getPort()));
    serverContext.setBundleCache(cache);
    // the node speaks, and so connects, only after the first run: the cache is in place by then
    Runnable restore = cache == null ? () -> {} : cache::restore;
    RefreshJob job = new RefreshJob(serverContext, reporting(identity), restore, later);
    if (policy != null) {
      policy.addListener(applied -> job.wake());
    }
    executor.accept(job);
    if (cache != null) {
      executor.accept(saveJob(serverContext, cache));
    }
  }

  /**
   * {@link OwnIdentity#refresh()} with one error line per policy that leaves no signature set, and
   * a warning for every new bundle that leaves out a due change of the hop keys.
   */
  private static Refresh reporting(OwnIdentity identity) {
    AtomicLong reported = new AtomicLong(-1);
    return () -> {
      try {
        Optional<String> signed = identity.refresh();
        identity
            .hopKeyChangeLeftOut()
            .ifPresent(why -> log.warn("the new key bundle keeps its hop keys: {}", why));
        return signed;
      } finally {
        // also when the refresh fails: the signature set is chosen before anything is written
        long epoch = identity.epochWithoutSignatureSet();
        if (epoch >= 0 && reported.getAndSet(epoch) != epoch) {
          log.error(
              "the crypto policy of epoch {} accepts no signature set of this build; the key bundle"
                  + " keeps its signature set",
              epoch);
        }
      }
    };
  }

  private static Job saveJob(ServerContext serverContext, BundleCacheKeeper cache) {
    return new Job(serverContext, CACHE_SAVE_INTERVAL_MILLIS, true) {
      @Override
      public void init() {
        // nothing to set up
      }

      @Override
      public void work() {
        cache.saveIfChanged();
      }
    };
  }

  /** {@link OwnIdentity#refresh()}; replaced in the tests of the job's pacing. */
  interface Refresh {
    Optional<String> run() throws GeneralSecurityException;
  }

  /** Runs a task once, after a delay; replaced in the tests. */
  interface Later {
    void run(Runnable task, long delayMillis);
  }

  static RefreshJob refreshJob(ServerContext serverContext, Refresh refresh) {
    return new RefreshJob(serverContext, refresh, () -> {}, JobScheduler::runLater);
  }

  static RefreshJob refreshJob(ServerContext serverContext, Refresh refresh, Later later) {
    return new RefreshJob(serverContext, refresh, () -> {}, later);
  }

  /**
   * Signs off the selector thread. Looks at once and then every minute whether a bundle is due, so
   * that a corrected clock is followed soon; such a look costs next to nothing. A failed run is
   * retried by the next one and, if that fails too, hourly. While the node has no bundle at all, a
   * failed run is instead repeated after 5, 30 and 120 seconds and then every five minutes, and the
   * ticks leave it to that. A clock that keeps jumping would make a bundle due on every tick, so
   * after {@value #SIGNATURE_BURST} signatures only one more is made per hour. Both are counted in
   * ticks, not with that clock.
   *
   * <p>A policy change wakes the job: it runs at once, whatever the ticks have used up, and repeats
   * a failed run after 5, 30 and 120 seconds and then every ten minutes until a run succeeds. Only
   * the root of the policy can cause one. Such a run is no tick, ends the back-off of the ticks and
   * never overlaps another run; wake-ups that arrive before it starts are one.
   */
  static final class RefreshJob extends Job {

    private final Refresh refresh;
    private final Runnable beforeFirstRun;
    private final Later later;

    /** Held for every run. */
    private final ReentrantLock runs = new ReentrantLock();

    private final AtomicBoolean wakeQueued = new AtomicBoolean();

    // guarded by runs
    private boolean prepared;
    private int wakes;
    private int failuresInARow;
    private int ticksToSkip;
    private boolean retryScheduled;
    private int signaturesLeft = SIGNATURE_BURST;
    private int ticksTowardsNextSignature;

    private RefreshJob(
        ServerContext serverContext, Refresh refresh, Runnable beforeFirstRun, Later later) {
      super(serverContext, REFRESH_INTERVAL_MILLIS, true);
      this.refresh = refresh;
      this.beforeFirstRun = beforeFirstRun;
      this.later = later;
    }

    @Override
    public void init() {
      // nothing to set up: what has to happen before the first run also has to for a wake-up
    }

    /** Asks for a run now. Returns at once. */
    void wake() {
      if (wakeQueued.compareAndSet(false, true)) {
        later.run(this::wokenRun, 0);
      }
    }

    @Override
    public void work() {
      runs.lock();
      try {
        tick();
      } finally {
        runs.unlock();
      }
    }

    private void tick() {
      earnSignature();
      if (retryScheduled && lacksBundle()) {
        return;
      }
      if (ticksToSkip > 0) {
        ticksToSkip--;
        return;
      }
      if (signaturesLeft == 0) {
        return;
      }
      try {
        if (refreshOnce()) {
          signaturesLeft--;
        }
      } catch (GeneralSecurityException e) {
        afterFailedTick();
        log.error(
            "could not refresh the identity key bundle{}: {}", consequence(), e.getMessage(), e);
      } catch (RuntimeException e) {
        afterFailedTick();
        // reported by Job
        throw e;
      }
    }

    private void afterFailedTick() {
      if (lacksBundle()) {
        retryLater(++wakes, 0);
      } else {
        backOff();
      }
    }

    private boolean lacksBundle() {
      OwnIdentity identity = serverContext.getOwnIdentity();
      return identity != null && identity.speaker().isEmpty();
    }

    /** What a failed run means while the node has no key bundle. */
    private String consequence() {
      return lacksBundle() ? " (no connections are accepted or dialled without one)" : "";
    }

    private void wokenRun() {
      runs.lock();
      try {
        // from here on a wake-up asks for another run
        wakeQueued.set(false);
        failuresInARow = 0;
        ticksToSkip = 0;
        attempt(++wakes, 0);
      } finally {
        runs.unlock();
      }
    }

    private void retry(int wake, int failed) {
      runs.lock();
      try {
        // a later wake-up has its own retries
        if (wake == wakes) {
          attempt(wake, failed);
        }
      } finally {
        runs.unlock();
      }
    }

    private void attempt(int wake, int failed) {
      try {
        refreshOnce();
        failuresInARow = 0;
        ticksToSkip = 0;
      } catch (GeneralSecurityException | RuntimeException | Error e) {
        // an Error too: what a scheduled task throws is seen by nobody
        log.error(
            "could not renew the identity key bundle{}: {}", consequence(), e.getMessage(), e);
        retryLater(wake, failed);
      }
    }

    private void retryLater(int wake, int failed) {
      long late = lacksBundle() ? NO_BUNDLE_RETRY_DELAY_MILLIS : LATE_RETRY_DELAY_MILLIS;
      long delay = failed < RETRY_DELAYS_MILLIS.length ? RETRY_DELAYS_MILLIS[failed] : late;
      retryScheduled = true;
      later.run(() -> retry(wake, Math.min(failed + 1, RETRY_DELAYS_MILLIS.length)), delay);
    }

    /**
     * @return whether a bundle was signed
     */
    private boolean refreshOnce() throws GeneralSecurityException {
      if (!prepared) {
        prepared = true;
        beforeFirstRun.run();
      }
      Optional<String> signed = refresh.run();
      failuresInARow = 0;
      retryScheduled = false;
      signed.ifPresent(bundle -> log.info("new key bundle: {}", bundle));
      return signed.isPresent();
    }

    private void earnSignature() {
      if (signaturesLeft == SIGNATURE_BURST) {
        ticksTowardsNextSignature = 0;
      } else if (++ticksTowardsNextSignature == TICKS_PER_SIGNATURE) {
        ticksTowardsNextSignature = 0;
        signaturesLeft++;
      }
    }

    private void backOff() {
      failuresInARow++;
      ticksToSkip = failuresInARow == 1 ? 0 : TICKS_BETWEEN_RETRIES - 1;
    }
  }
}
