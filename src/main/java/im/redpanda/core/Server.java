package im.redpanda.core;

import im.redpanda.identity.KademliaId;
import im.redpanda.mailbox.OutboundStore;
import im.redpanda.ops.Settings;
import im.redpanda.routing.PeerPerformanceTestSchedulerJob;
import im.redpanda.routing.graph.NodeStoreMaintainJob;
import im.redpanda.transport.ConnectionHandler;
import im.redpanda.transport.ConnectionReaderThread;
import im.redpanda.transport.OutboundHandler;
import im.redpanda.transport.Peer;
import im.redpanda.transport.RequestPeerListJob;
import im.redpanda.transport.Saver;
import im.redpanda.updater.HTTPServer;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class Server {

  /**
   * Protocol version. 23 = MS03 crypto (Ed25519/X25519/AES-256-GCM). The retired v22 protocol
   * (brainpool/AES-CTR) was shut down in the sdd02 phase-1 release (2026-07, MS03 Decision 10) and
   * its code path removed in phase 2; see {@link ConnectionReaderThread#parseHandshake}.
   */
  public static final int VERSION = 23;

  public static final String MAGIC = "k3gV";
  private static volatile boolean shuttingDown = false;

  /** The time all shutdown calls of one lifecycle share, from the first call on. */
  private static final long SHUTDOWN_BUDGET_MILLIS = 8_000;

  private static final long SHUTDOWN_GRACE_MILLIS = 500;

  /** Tests shorten this; it is read when a shutdown begins. */
  static volatile long shutdownBudgetMillis = SHUTDOWN_BUDGET_MILLIS;

  /**
   * Guards {@link #shutdownState} and the fields of it. Never held while waiting.
   *
   * <p>The state is separate from {@link #shuttingDown}, which is the "stop doing work" signal
   * every other thread polls and which callers may set themselves <i>before</i> calling shutdown.
   */
  private static final Object SHUTDOWN_LOCK = new Object();

  /** {@code null} until a shutdown begins. */
  private static ShutdownState shutdownState;

  private static volatile Runnable onShutdownBegin;

  /** Tests replace this to have the start of the persisting thread fail. */
  static volatile Consumer<Thread> persistThreadStarter = Thread::start;

  private static final class ShutdownState {
    final long budgetMillis = shutdownBudgetMillis;
    final long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(budgetMillis);
    Attempt attempt;
    boolean expiryReported;

    long nanosLeft() {
      return deadlineNanos - System.nanoTime();
    }
  }

  /** One run over the persisting steps. */
  private static final class Attempt {
    final CountDownLatch done = new CountDownLatch(1);
    volatile String step = "starting";
    volatile boolean succeeded;
    volatile Throwable failure;
  }

  private static final AtomicInteger outBytes = new AtomicInteger(0);
  private static final AtomicInteger inBytes = new AtomicInteger(0);
  private ConnectionHandler connectionHandler;
  private static OutboundHandler outboundHandler;
  private static final Logger log = LoggerFactory.getLogger(Server.class);

  public Server(ServerContext serverContext, ConnectionHandler connectionHandler) {
    this.connectionHandler = connectionHandler;
    outboundHandler = new OutboundHandler(serverContext);
  }

  public static void startUpRoutines(ServerContext serverContext) {
    Settings.init(serverContext);

    new HTTPServer(serverContext, Settings.HTTP_PORT).start();

    outboundHandler.start();

    // restore peers
    Map<KademliaId, Peer> peers = Saver.loadPeers();
    for (Peer p : peers.values()) {
      serverContext.getPeerList().add(p);
    }
    serverContext.getPeerList().setRestorePending(false);
    log.info("Restored {} peers from disk", peers.size());

    startNetworkJobs(serverContext);
  }

  static void startNetworkJobs(ServerContext serverContext) {
    // the performance tests and the node graph need node ids with keys, which protocol 24 lacks
    boolean graph = !serverContext.isProtocol24();
    if (graph) {
      new PeerPerformanceTestSchedulerJob(serverContext).start();
    }
    new RequestPeerListJob(serverContext).start();
    if (graph) {
      new NodeStoreMaintainJob(serverContext).start();
    }
  }

  /**
   * Persists the node's state (settings, peers, node graph, node cache) and closes the mailbox
   * store and the {@code NodeStore}. Every production path calls it twice: {@code ServerRestartJob}
   * and the console call it and then {@code System.exit(0)}, which runs the JVM hook of {@code
   * App}.
   *
   * <ul>
   *   <li>The work runs once; a call after it completed returns at once.
   *   <li>A call while it is in flight waits for it, or the JVM would halt under the writing
   *       thread.
   *   <li>A run in which a step threw does not count: the other steps still run, the caller which
   *       started it gets the exception, and a waiting or later caller tries again.
   *   <li>All calls share one budget of 8 s from the first one. When it is used up, a warning names
   *       the unfinished step and the call returns.
   *   <li>Interrupting the caller does not cut the work short; the flag stays set.
   * </ul>
   *
   * <p>{@link #setShuttingDown(boolean)} with {@code false} resets all of this.
   */
  public static void shutdown(ServerContext serverContext) {
    ShutdownState state = beginShutdown();
    boolean completed;
    synchronized (SHUTDOWN_LOCK) {
      completed = state.attempt != null && state.attempt.succeeded;
    }
    if (completed) {
      log.info("shutdown already completed, skipping this call");
      return;
    }

    Server.shuttingDown = true;

    // let the other threads notice the signal
    boolean interrupted = false;
    try {
      TimeUnit.NANOSECONDS.sleep(
          Math.min(TimeUnit.MILLISECONDS.toNanos(SHUTDOWN_GRACE_MILLIS), state.nanosLeft()));
    } catch (InterruptedException e) {
      interrupted = true;
    }

    try {
      while (true) {
        Attempt attempt;
        boolean mine = false;
        synchronized (SHUTDOWN_LOCK) {
          attempt = state.attempt;
          boolean failed = attempt != null && attempt.done.getCount() == 0 && !attempt.succeeded;
          if (attempt == null || (failed && state.nanosLeft() > 0)) {
            attempt = new Attempt();
            state.attempt = attempt;
            mine = true;
          }
        }
        if (mine) {
          run(serverContext, state, attempt);
        }

        interrupted |= awaitInFlight(attempt.done, state);

        if (attempt.succeeded) {
          return;
        }
        if (attempt.done.getCount() > 0 || state.nanosLeft() <= 0) {
          reportExpiry(state);
          return;
        }
        if (mine) {
          rethrow(attempt.failure);
        }
        // the attempt this caller waited for failed: try again
      }
    } finally {
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }

  /**
   * Starts the clock of the shutdown budget, if it is not running yet. {@link
   * #shutdown(ServerContext)} does this itself; the JVM hook calls it before anything else.
   */
  public static void beginShutdownClock() {
    beginShutdown();
  }

  /** {@code listener} runs once per lifecycle, when the clock of the shutdown budget starts. */
  public static void setOnShutdownBegin(Runnable listener) {
    onShutdownBegin = listener;
  }

  private static ShutdownState beginShutdown() {
    ShutdownState state;
    synchronized (SHUTDOWN_LOCK) {
      if (shutdownState != null) {
        return shutdownState;
      }
      state = new ShutdownState();
      shutdownState = state;
    }
    Runnable listener = onShutdownBegin;
    if (listener != null) {
      try {
        listener.run();
      } catch (RuntimeException | Error e) {
        // the shutdown itself must go on
        log.warn("shutdown listener failed", e);
      }
    }
    return state;
  }

  /**
   * Runs the persisting steps on a thread of their own, so that the caller can stop waiting. If
   * that cannot be started, they run on the caller's thread.
   */
  private static void run(ServerContext serverContext, ShutdownState state, Attempt attempt) {
    Runnable work = () -> persist(serverContext, state, attempt);
    try {
      persistThreadStarter.accept(
          Thread.ofPlatform().name("shutdown-persist").daemon().unstarted(work));
    } catch (RuntimeException | Error e) {
      log.warn("could not start the shutdown thread, saving on the calling thread", e);
      work.run();
    }
  }

  /** The small state files go first, the node cache, which takes the longest, last. */
  private static void persist(ServerContext serverContext, ShutdownState state, Attempt attempt) {
    try {
      runSteps(serverContext, state, attempt);
      attempt.succeeded = attempt.failure == null;
    } finally {
      attempt.done.countDown();
    }
  }

  private static void runSteps(ServerContext serverContext, ShutdownState state, Attempt attempt) {
    runStep(
        attempt,
        "local settings",
        () -> serverContext.getLocalSettings().save(serverContext.getPort()));
    runStep(attempt, "peers", () -> Saver.savePeers(serverContext.getPeerList()));
    runStep(attempt, "node graph", () -> serverContext.getNodeStore().saveGraph());
    BundleCacheKeeper bundleCache = serverContext.getBundleCache();
    if (bundleCache != null) {
      runStep(attempt, "key bundle cache", bundleCache::saveIfChanged);
    }
    OutboundStore outboundStore = serverContext.getOutboundStore();
    if (outboundStore != null) {
      // at most half of the budget, so that a slow disk leaves time for the node cache
      long share = TimeUnit.MILLISECONDS.toNanos(state.budgetMillis) / 2;
      runStep(
          attempt,
          "mailbox store",
          () -> outboundStore.closeBy(System.nanoTime() + Math.min(share, state.nanosLeft())));
    }
    runStep(
        attempt,
        "node cache",
        () -> serverContext.getNodeStore().saveAndClose(state.deadlineNanos));
  }

  private static void runStep(Attempt attempt, String name, Runnable step) {
    attempt.step = name;
    try {
      step.run();
    } catch (Throwable e) {
      if (attempt.failure == null) {
        attempt.failure = e;
      } else {
        attempt.failure.addSuppressed(e);
      }
      log.warn("shutdown step '{}' failed", name, e);
    }
  }

  /**
   * Waits for {@code done}, at most until the deadline and through interrupts.
   *
   * @return whether the calling thread was interrupted while waiting
   */
  private static boolean awaitInFlight(CountDownLatch done, ShutdownState state) {
    boolean interrupted = false;
    long left = state.nanosLeft();
    while (done.getCount() > 0 && left > 0) {
      try {
        done.await(left, TimeUnit.NANOSECONDS);
      } catch (InterruptedException e) {
        interrupted = true;
      }
      left = state.nanosLeft();
    }
    return interrupted;
  }

  /** One line per lifecycle. */
  private static void reportExpiry(ShutdownState state) {
    String step;
    synchronized (SHUTDOWN_LOCK) {
      if (state.expiryReported) {
        return;
      }
      state.expiryReported = true;
      step = state.attempt == null ? "not started" : state.attempt.step;
    }
    log.warn(
        "shutdown not finished within {} ms, giving up on step '{}'", state.budgetMillis, step);
  }

  private static void rethrow(Throwable failure) {
    if (failure instanceof RuntimeException e) {
      throw e;
    }
    if (failure instanceof Error e) {
      throw e;
    }
    throw new IllegalStateException("shutdown failed", failure);
  }

  public void start() {
    connectionHandler.start();
  }

  public static boolean isShuttingDown() {
    return shuttingDown;
  }

  /**
   * Sets the "stop doing work" signal. Clearing it also re-arms {@link #shutdown(ServerContext)},
   * which is how a single JVM can run several node lifecycles in sequence (tests).
   */
  public static void setShuttingDown(boolean shuttingDown) {
    Server.shuttingDown = shuttingDown;
    if (!shuttingDown) {
      synchronized (SHUTDOWN_LOCK) {
        shutdownState = null;
      }
    }
  }

  public static int getOutBytes() {
    return outBytes.get();
  }

  public static void addOutBytes(int bytes) {
    outBytes.addAndGet(bytes);
  }

  public static int getInBytes() {
    return inBytes.get();
  }

  public static void addInBytes(int bytes) {
    inBytes.addAndGet(bytes);
  }

  public static OutboundHandler getOutboundHandler() {
    return outboundHandler;
  }

  public static void setOutboundHandler(OutboundHandler outboundHandler) {
    Server.outboundHandler = outboundHandler;
  }
}
