package im.redpanda.core;

import im.redpanda.mailbox.OutboundStore;
import im.redpanda.ops.Settings;
import im.redpanda.routing.PeerPerformanceTestSchedulerJob;
import im.redpanda.routing.graph.NodeStoreMaintainJob;
import im.redpanda.transport.ConnectionHandler;
import im.redpanda.transport.ConnectionReaderThread;
import im.redpanda.transport.OutboundHandler;
import im.redpanda.transport.RequestPeerListJob;
import im.redpanda.transport.Saver;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.stream.Collectors;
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

  /** One run over the persisting steps of the nodes. */
  private static final class Attempt {
    final CountDownLatch done = new CountDownLatch(1);
    final List<NodeRun> runs;
    volatile boolean succeeded;
    volatile Throwable failure;

    Attempt(List<ServerContext> nodes) {
      runs = nodes.stream().map(NodeRun::new).toList();
    }

    boolean covers(List<ServerContext> nodes) {
      return runs.stream().map(run -> run.node).toList().containsAll(nodes);
    }

    /** The steps of several nodes fail on threads of their own. */
    synchronized void fail(Throwable e) {
      if (failure == null) {
        failure = e;
      } else if (failure != e) {
        failure.addSuppressed(e);
      }
    }

    /** How the log names a step: with several nodes, by the port of its node as well. */
    String label(NodeRun run, String step) {
      return runs.size() == 1 ? step : step + " of the node on port " + run.node.getPort();
    }

    /** The steps the unfinished nodes are at, or, if all are through, the last ones. */
    String openSteps() {
      List<NodeRun> open = runs.stream().filter(run -> !run.finished).toList();
      return (open.isEmpty() ? runs : open)
          .stream().map(run -> label(run, run.step)).collect(Collectors.joining(", "));
    }
  }

  /** The steps of one node within an attempt. */
  private static final class NodeRun {
    final ServerContext node;
    volatile String step = "starting";
    volatile boolean finished;

    NodeRun(ServerContext node) {
      this.node = node;
    }
  }

  private ConnectionHandler connectionHandler;
  private static final Logger log = LoggerFactory.getLogger(Server.class);

  public Server(ServerContext serverContext, ConnectionHandler connectionHandler) {
    this.connectionHandler = connectionHandler;
    serverContext.setOutboundHandler(new OutboundHandler(serverContext));
  }

  public static void startUpRoutines(ServerContext serverContext) {
    Settings.init(serverContext);

    serverContext.getOutboundHandler().start();

    // restore peers
    int restored = Saver.restorePeers(serverContext);
    serverContext.getPeerList().setRestorePending(false);
    log.info("Restored {} peers from disk", restored);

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
   * Persists the state (settings, peers, node graph, node cache) of every started node of the
   * process and closes their mailbox stores and {@code NodeStore}s, several nodes at the same time.
   * A node which starts meanwhile is saved by another run. A group none of whose nodes counts as
   * started (tools, tests) has the given one saved. Every production path calls it twice: {@code
   * ProcessRestart} and the console call it and then {@code System.exit(0)}, which runs the JVM
   * hook of {@code App}.
   *
   * <ul>
   *   <li>The work runs once; a call after it completed returns at once.
   *   <li>A call while it is in flight waits for it, or the JVM would halt under the writing
   *       thread.
   *   <li>A run in which a step threw does not count: the other steps and nodes still run, the
   *       caller which started it gets the exception, and a waiting or later caller tries again.
   *   <li>All calls share one budget of 8 s from the first one. When it is used up, a warning names
   *       the unfinished steps and the call returns.
   *   <li>Interrupting the caller does not cut the work short; the flag stays set.
   * </ul>
   *
   * <p>{@link #setShuttingDown(boolean)} with {@code false} resets all of this.
   */
  public static void shutdown(ServerContext serverContext) {
    ShutdownState state = beginShutdown();
    boolean completed;
    synchronized (SHUTDOWN_LOCK) {
      completed = completed(state.attempt, serverContext);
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
          // one which failed, or which was taken before a further node had started
          boolean again =
              attempt != null && attempt.done.getCount() == 0 && !completed(attempt, serverContext);
          if (attempt == null || (again && state.nanosLeft() > 0)) {
            attempt = new Attempt(nodesToSave(serverContext));
            state.attempt = attempt;
            mine = true;
          }
        }
        if (mine) {
          run(state, attempt);
        }

        interrupted |= awaitInFlight(attempt.done, state);

        if (completed(attempt, serverContext)) {
          return;
        }
        if (attempt.done.getCount() > 0 || state.nanosLeft() <= 0) {
          reportExpiry(state);
          return;
        }
        if (mine && !attempt.succeeded) {
          rethrow(attempt.failure);
        }
        // the attempt failed or did not have every node: try again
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

  /** Whether {@code attempt} has saved every node which has started by now. */
  private static boolean completed(Attempt attempt, ServerContext serverContext) {
    return attempt != null && attempt.succeeded && attempt.covers(nodesToSave(serverContext));
  }

  private static List<ServerContext> nodesToSave(ServerContext serverContext) {
    List<ServerContext> started = serverContext.getGroup().startedNodes();
    return started.isEmpty() ? List.of(serverContext) : started;
  }

  /**
   * Runs the persisting steps on a thread of their own, so that the caller can stop waiting. If
   * that cannot be started, they run on the caller's thread.
   */
  private static void run(ShutdownState state, Attempt attempt) {
    startOrRun("shutdown-persist", () -> persist(state, attempt));
  }

  private static void startOrRun(String name, Runnable work) {
    try {
      persistThreadStarter.accept(Thread.ofPlatform().name(name).daemon().unstarted(work));
    } catch (RuntimeException | Error e) {
      log.warn("could not start the shutdown thread, saving on the calling thread", e);
      work.run();
    }
  }

  private static void persist(ShutdownState state, Attempt attempt) {
    try {
      if (attempt.runs.size() == 1) {
        runNode(state, attempt, attempt.runs.get(0));
      } else {
        runAtOnce(state, attempt);
      }
      attempt.succeeded =
          attempt.failure == null && attempt.runs.stream().allMatch(run -> run.finished);
    } finally {
      attempt.done.countDown();
    }
  }

  /** Each node on a thread of its own, so that a slow one does not use up the others' time. */
  private static void runAtOnce(ShutdownState state, Attempt attempt) {
    CountDownLatch all = new CountDownLatch(attempt.runs.size());
    for (NodeRun run : attempt.runs) {
      startOrRun(
          "shutdown-persist-" + run.node.getPort(),
          () -> {
            try {
              runNode(state, attempt, run);
            } finally {
              all.countDown();
            }
          });
    }
    boolean interrupted = false;
    while (all.getCount() > 0) {
      try {
        all.await();
      } catch (InterruptedException e) {
        interrupted = true;
      }
    }
    if (interrupted) {
      Thread.currentThread().interrupt();
    }
  }

  /** What a node throws outside its steps fails the attempt as well. */
  private static void runNode(ShutdownState state, Attempt attempt, NodeRun run) {
    try {
      runSteps(state, attempt, run);
    } catch (Throwable e) {
      attempt.fail(e);
      log.warn("shutdown step '{}' failed", attempt.label(run, run.step), e);
    }
  }

  /** The small state files go first, the node cache, which takes the longest, last. */
  private static void runSteps(ShutdownState state, Attempt attempt, NodeRun run) {
    ServerContext serverContext = run.node;
    runStep(
        attempt,
        run,
        "local settings",
        () -> serverContext.getLocalSettings().save(serverContext.getPort()));
    runStep(attempt, run, "peers", () -> Saver.savePeers(serverContext));
    runStep(attempt, run, "node graph", () -> serverContext.getNodeStore().saveGraph());
    BundleCacheKeeper bundleCache = serverContext.getBundleCache();
    if (bundleCache != null) {
      runStep(attempt, run, "key bundle cache", bundleCache::saveIfChanged);
    }
    OutboundStore outboundStore = serverContext.getOutboundStore();
    if (outboundStore != null) {
      // at most half of the budget, so that a slow disk leaves time for the node cache
      long share = TimeUnit.MILLISECONDS.toNanos(state.budgetMillis) / 2;
      runStep(
          attempt,
          run,
          "mailbox store",
          () -> outboundStore.closeBy(System.nanoTime() + Math.min(share, state.nanosLeft())));
    }
    runStep(
        attempt,
        run,
        "node cache",
        () -> serverContext.getNodeStore().saveAndClose(state.deadlineNanos));
    run.finished = true;
  }

  private static void runStep(Attempt attempt, NodeRun run, String name, Runnable step) {
    run.step = name;
    try {
      step.run();
    } catch (Throwable e) {
      attempt.fail(e);
      log.warn("shutdown step '{}' failed", attempt.label(run, name), e);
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
      step = state.attempt == null ? "not started" : state.attempt.openSteps();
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
}
