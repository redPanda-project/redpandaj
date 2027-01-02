package im.redpanda;

import im.redpanda.core.LocalSettings;
import im.redpanda.core.OwnIdentityStartup;
import im.redpanda.core.PolicyStartup;
import im.redpanda.core.Server;
import im.redpanda.core.ServerContext;
import im.redpanda.core.UpdateStartup;
import im.redpanda.crypto.provider.bc.BcProviderRegistration;
import im.redpanda.dht.KadRefreshJob;
import im.redpanda.dht.KademliaSearchJobHousekeeper;
import im.redpanda.mailbox.OhAnnounceJob;
import im.redpanda.mailbox.OutboundCleanupJob;
import im.redpanda.mailbox.OutboundService;
import im.redpanda.mailbox.OutboundStore;
import im.redpanda.ops.Log;
import im.redpanda.ops.Settings;
import im.redpanda.ops.UpTimeReporterJob;
import im.redpanda.ops.driver.ListenConsole;
import im.redpanda.ops.driver.SaveJobs;
import im.redpanda.routing.GMManagerCleanJobs;
import im.redpanda.routing.graph.Node;
import im.redpanda.routing.graph.NodeConnectionPointsSeenJob;
import im.redpanda.routing.graph.NodeInfoSetRefreshJob;
import im.redpanda.routing.graph.NodeStore;
import im.redpanda.transport.ByteBufferPool;
import im.redpanda.transport.ConnectionHandler;
import im.redpanda.transport.PeerJobs;
import im.redpanda.transport.SeedPins;
import io.sentry.Sentry;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.function.Consumer;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/** Hello world! */
public class App {

  private static final Logger logger = LogManager.getLogger();

  private static final long SENTRY_FLUSH_TIMEOUT_MILLIS = 5_000;

  /** Counted from the start of the shutdown; above the budget of {@link Server#shutdown}. */
  private static final long SHUTDOWN_HALT_MILLIS = 10_000;

  /** Tests shorten this; it is read when a shutdown begins. */
  static volatile long shutdownHaltMillis = SHUTDOWN_HALT_MILLIS;

  public static void main(String[] args) throws IOException {

    System.out.println(
        """
                          _ _____                _      \s
                         | |  __ \\              | |     \s
             _ __ ___  __| | |__) |_ _ _ __   __| | __ _\s
            | '__/ _ \\/ _` |  ___/ _` | '_ \\ / _` |/ _` |
            | | |  __/ (_| | |  | (_| | | | | (_| | (_| |
            |_|  \\___|\\__,_|_|   \\__,_|_| |_|\\__,_|\\__,_|               - p2p chat, https://github.com/redPanda-project/redpandaj
                                                        \s
                                                         """);

    System.out.println("Starting redpanda " + App.class.getPackage().getImplementationVersion());

    initLogger();

    boolean activateSentry = false;
    if (args.length > 0) {
      String sentryExtras = args[0];
      String[] split = sentryExtras.split("=");
      if (split[1].equals("yes")) {
        activateSentry = true;
      }
    }

    logger.info("Activate Sentry: " + activateSentry);

    String gitRev = readGitProperties();

    if (activateSentry) {
      Sentry.init(
          options -> {
            options.setDsn("https://eefa8afdcdb7418995f6306c136546c7@sentry.io/1400313");
            options.setRelease(gitRev);
          });

      Sentry.configureScope(scope -> scope.setContexts("gitRev", gitRev));

      Log.sentryAllowed = true;
    }

    // Fail fast, before anything reads or writes node state, if the crypto registry cannot be
    // built or its algorithms do not compute: every later first use would report it as something
    // else (an unreadable identity file, a malformed garlic message, ...). After Sentry.init, which
    // reads no node state, so that a broken jar rolled out by the updater still reports (pinned by
    // AppCryptoStartCheckTest).
    if (!cryptoStartCheck()) {
      System.exit(1);
    }

    if (gitRev != null) {
      logger.info("found git revision: " + gitRev + " Sentry: " + activateSentry);
    } else {
      logger.warn("Warning, no git revision found...");
    }

    ServerContext first = startNodes(Settings.NODES);

    new ListenConsole(first).start();
  }

  /**
   * Starts {@code count} nodes in this process, the first one before the others. If a further node
   * cannot be started, the process ends with exit code 1 and saves those which run.
   *
   * @return the first node
   */
  static ServerContext startNodes(int count) {
    if (count > 1) {
      reportSeveralNodes(count, Settings.joinsByDefault());
      String configured = System.getenv("PORT");
      int from = configured == null ? Settings.getStartPort() : Integer.parseInt(configured);
      if (from + count - 1 > 65535) {
        logger.error("{} nodes from port {} on would pass port 65535, not starting", count, from);
        System.exit(1);
      }
    }
    // the one pool of the process, before the first node uses it
    ByteBufferPool.init(count);

    ServerContext first = new ServerContext();
    startServer(first);
    startFurther(first, count, App::startServer);
    return first;
  }

  /** Starts the further nodes one after the other, none any more once a shutdown has begun. */
  static void startFurther(ServerContext first, int count, Consumer<ServerContext> start) {
    Thread starting = Thread.currentThread();
    Thread.UncaughtExceptionHandler before = starting.getUncaughtExceptionHandler();
    for (int i = 2; i <= count && !Server.isShuttingDown(); i++) {
      // nothing here goes on after a failed start: it leaves the thread, whose handler then ends
      // the process, and that saves the nodes which run
      starting.setUncaughtExceptionHandler(exitOnFailedStart(i, count));
      start.accept(new ServerContext(first));
    }
    starting.setUncaughtExceptionHandler(before);
  }

  private static Thread.UncaughtExceptionHandler exitOnFailedStart(int node, int count) {
    return (thread, e) -> {
      // a start which the end of the process cuts short is no error, and the process ends anyway
      if (Server.isShuttingDown()) {
        return;
      }
      logger.error("could not start node {} of {}, stopping the process", node, count, e);
      System.exit(1);
    };
  }

  static void reportSeveralNodes(int count, boolean joinsByDefault) {
    logger.info("{} nodes in this process; this setting is for labs and tests only", count);
    if (joinsByDefault) {
      logger.warn(
          "no known nodes are configured: the {} nodes of this process would join the public"
              + " network; the setting is for labs and tests only",
          count);
    }
  }

  /**
   * The start-up check of the crypto core: registers the BouncyCastle JCA provider, builds the
   * protocol-23 crypto registry and runs the known-answer {@link CryptoSelfTest} on its ports. The
   * self test draws no randomness; nothing here touches a file.
   *
   * <p>The provider registration is kept for behavioural parity with 0bcb045 only: no code path
   * asks for the JCA provider "BC" (see BcProviderRegistration). It is part of the check so that a
   * jar without {@code BouncyCastleProvider} stops with the fatal line and a Sentry report instead
   * of a bare {@code NoClassDefFoundError} before Sentry is up (review 06, finding 4). App is the
   * composition root, the one place that knows the crypto adapter package (MS-CA §8.1, TD320).
   *
   * @return whether the node may start; if not, the fatal line has been logged
   */
  static boolean cryptoStartCheck() {
    return cryptoRegistryUsable(
        () -> {
          BcProviderRegistration.ensureRegistered();
          CryptoSelfTest.run();
        });
  }

  /**
   * Runs {@code check} and reports whether it completed. If it fails, logs one fatal line naming
   * the failure (whose message names its cause) and reports the failure itself to Sentry when
   * Sentry is enabled, waiting a bounded time for its delivery; the caller then must not start the
   * node. The failure branch throws nothing.
   *
   * <p>Not through {@code Log.sentry}, which does not wait for delivery: the caller exits right
   * away.
   */
  static boolean cryptoRegistryUsable(Runnable check) {
    try {
      check.run();
      return true;
    } catch (RuntimeException | LinkageError e) {
      logger.fatal(
          "the crypto registry is not usable - redpanda cannot start (no node state was read or"
              + " written): {}",
          e.toString(),
          e);
      if (Log.sentryAllowed) {
        reportToSentry(e);
      }
      return false;
    }
  }

  private static void reportToSentry(Throwable failure) {
    try {
      Sentry.captureException(failure);
      // the caller exits right away: deliver the event first
      Sentry.flush(SENTRY_FLUSH_TIMEOUT_MILLIS);
    } catch (RuntimeException | LinkageError e) {
      logger.error("could not report the crypto start failure to Sentry: {}", e.toString(), e);
    }
  }

  private static void startServer(ServerContext serverContext) {
    ConnectionHandler connectionHandler = new ConnectionHandler(serverContext, true);
    serverContext.setConnectionHandler(connectionHandler);
    connectionHandler.listen(Settings.PROTOCOL_24, Settings.HIDDEN);
    // one node alone goes on without a socket; a further one counts as not started
    if (serverContext.getNumber() > 0 && serverContext.getPort() < 0) {
      throw new IllegalStateException("could not open the listening socket");
    }
    serverContext.setProtocol24(Settings.PROTOCOL_24);
    // before any thread starts, so that an unusable test root stops the node as a whole
    PolicyStartup.start(serverContext);
    SeedPins.start(serverContext);
    UpdateStartup.start(serverContext);
    serverContext.setLocalSettings(LocalSettings.load(serverContext.getPort()));
    serverContext.setNodeId(serverContext.getLocalSettings().getMyIdentity());
    serverContext.setNodeStore(NodeStore.buildWithDiskCache(serverContext));

    // Outbound Service V1 Init
    OutboundStore outboundStore = OutboundStore.forContext(serverContext);
    serverContext.setOutboundStore(outboundStore);
    serverContext.setOutboundService(new OutboundService(outboundStore, serverContext));

    // with protocol 24 the node has its id only with its key bundle, when it serves its socket
    if (serverContext.isProtocol24()) {
      connectionHandler.whenServing().thenRun(() -> logStarted(serverContext));
    } else {
      logStarted(serverContext);
    }

    // until Server.startUpRoutines has restored them, a shutdown must not write the peers file
    serverContext.getPeerList().setRestorePending(true);
    registerShutdownHook(serverContext);

    Server server = new Server(serverContext, connectionHandler);
    server.start();

    initServerNode(serverContext);

    Server.startUpRoutines(serverContext);

    // one job per process counts the Sentry limit down
    if (serverContext.getGroup().first() == serverContext) {
      Log.init(serverContext);
    }

    startPermanentJobsWithServerContext(serverContext);
  }

  private static void logStarted(ServerContext serverContext) {
    logger.info(
        "started node with KademliaId: "
            + serverContext.getOwnNodeId()
            + " port: "
            + serverContext.getPort());
  }

  /**
   * Counts the node as started, so that a shutdown saves it. With the first node of the process:
   * the JVM shutdown hook and the watchdog which ends the process if the shutdown hangs.
   */
  static void registerShutdownHook(ServerContext serverContext) {
    if (!serverContext.getGroup().started(serverContext)) {
      return;
    }
    Server.setOnShutdownBegin(
        () -> armShutdownWatchdog(shutdownHaltMillis, () -> Runtime.getRuntime().halt(0)));
    Runtime.getRuntime().addShutdownHook(new Thread(() -> runShutdownHook(serverContext)));
  }

  private static void runShutdownHook(ServerContext serverContext) {
    // first of all: this arms the watchdog, also if the logging below does not return
    Server.beginShutdownClock();
    Thread current = Thread.currentThread();
    current.setName(current.getName() + " - shutdownhook");
    try {
      logger.info("started shutdownhook...");
      Server.shutdown(serverContext);
      logger.info("shutdownhook done");
    } catch (RuntimeException | Error e) {
      logger.error("shutdownhook failed", e);
    } finally {
      // TD222: log4j's own shutdown hook is disabled in log4j2.xml, so the logging
      // configuration stays alive for the whole shutdown (it used to be stopped ~2 ms
      // into this hook, which swallowed every line Server.shutdown() logged). Stopping
      // the context here, as the very last action, is what replaces it.
      LogManager.shutdown();
    }
  }

  /**
   * Ends the process by {@code halt} if it is still running after {@code millis}: on a hung disk
   * logging can block too, so this depends on neither the logger nor the shutdown itself.
   */
  @SuppressWarnings("java:S6881") // deliberate: hung disk I/O can pin all virtual-thread carriers
  static Thread armShutdownWatchdog(long millis, Runnable halt) {
    return Thread.ofPlatform()
        .name("shutdown-watchdog")
        .daemon()
        .start(
            () -> {
              try {
                Thread.sleep(millis);
                // on a thread of its own: a blocked stderr must not hold up the halt
                Thread note =
                    Thread.ofPlatform()
                        .daemon()
                        .start(() -> System.err.println("shutdown hangs, halting the process"));
                note.join(200);
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
              } finally {
                halt.run();
              }
            });
  }

  /** The own node of the graph. With protocol 24 there is none: the graph needs keys. */
  static void initServerNode(ServerContext serverContext) {
    if (serverContext.isProtocol24()) {
      return;
    }
    Node serverNode = serverContext.getNodeStore().get(serverContext.getNodeId().getKademliaId());
    if (serverNode == null) {
      serverNode = new Node(serverContext, serverContext.getNodeId());
    }
    serverContext.setNode(serverNode);
    serverContext.getNodeStore().getNodeGraph().addVertex(serverNode);
  }

  private static void startPermanentJobsWithServerContext(ServerContext serverContext) {
    new PeerJobs(serverContext).start();
    new SaveJobs(serverContext).start();
    new GMManagerCleanJobs(serverContext).start();
    new KadRefreshJob(serverContext).start();
    // evicts expired entries from this node's search blacklist, which is fed
    // from inbound (peer-controlled) search requests and would otherwise grow unboundedly
    new KademliaSearchJobHousekeeper(serverContext).start();
    startGraphJobs(serverContext);
    new NodeConnectionPointsSeenJob(serverContext).start();
    new UpTimeReporterJob(serverContext).start();
    new OutboundCleanupJob(serverContext).start();
    new OhAnnounceJob(serverContext).start();
    OwnIdentityStartup.start(serverContext);
    serverContext
        .getOutboundService()
        .setOhRegisteredListener(
            ohId -> OhAnnounceJob.announceNewRegistration(serverContext, ohId));
  }

  /** Signs the entry points of the own graph node with its key; protocol 24 has neither. */
  static void startGraphJobs(ServerContext serverContext) {
    if (!serverContext.isProtocol24()) {
      new NodeInfoSetRefreshJob(serverContext).start();
    }
  }

  private static void initLogger() {
    logger.info("redPanda started.");
  }

  public static String readGitProperties() throws IOException {
    String gitRev = null;
    try (InputStream is = App.class.getResourceAsStream("/git.properties")) {
      if (is == null) {
        return null;
      }
      try (BufferedReader br =
          new BufferedReader(new InputStreamReader(is, StandardCharsets.UTF_8))) {
        String line;
        while ((line = br.readLine()) != null) {
          if (line.startsWith("git.commit.id.abbrev=")) {
            int separatorIndex = line.indexOf('=');
            if (separatorIndex >= 0 && separatorIndex + 1 < line.length()) {
              gitRev = line.substring(separatorIndex + 1);
            }
          }
        }
      }
    }
    return gitRev;
  }
}
