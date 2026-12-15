package im.redpanda;

import im.redpanda.core.LocalSettings;
import im.redpanda.core.Server;
import im.redpanda.core.ServerContext;
import im.redpanda.crypto.provider.bc.BcProviderRegistration;
import im.redpanda.crypto.suite.Protocol23Suites;
import im.redpanda.dht.KadRefreshJob;
import im.redpanda.dht.KademliaSearchJobHousekeeper;
import im.redpanda.mailbox.OhAnnounceJob;
import im.redpanda.mailbox.OutboundCleanupJob;
import im.redpanda.mailbox.OutboundService;
import im.redpanda.mailbox.OutboundStore;
import im.redpanda.ops.Log;
import im.redpanda.ops.ServerRestartJob;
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
import io.sentry.Sentry;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/** Hello world! */
public class App {

  private static final Logger logger = LogManager.getLogger();

  public static void main(String[] args) throws IOException {

    // Composition root: the one place that knows the crypto adapter package (MS-CA §8.1, TD320).
    // Kept for behavioural parity with 0bcb045 only: no code path asks for the JCA provider "BC"
    // (see BcProviderRegistration).
    BcProviderRegistration.ensureRegistered();

    // Fail fast, before anything reads or writes node state, if the crypto registry cannot be
    // built: every later first use would report it as something else (an unreadable identity
    // file, a malformed garlic message, ...).
    if (!cryptoRegistryUsable(App::touchCryptoRegistry)) {
      System.exit(1);
    }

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

    if (gitRev != null) {
      logger.info("found git revision: " + gitRev + " Sentry: " + activateSentry);
    } else {
      logger.warn("Warning, no git revision found...");
    }

    ServerContext serverContext = new ServerContext();
    startServer(serverContext);

    new ListenConsole(serverContext).start();
  }

  /** Builds the protocol-23 crypto registry (on first use) by asking it for every suite in use. */
  private static void touchCryptoRegistry() {
    Protocol23Suites.link();
    Protocol23Suites.onion();
    Protocol23Suites.signature();
  }

  /**
   * The start-up check of the crypto registry: runs {@code touchRegistry} and reports whether it
   * completed. If it fails, logs one fatal line that names the failure and its whole cause chain;
   * the caller then must not start the node.
   */
  static boolean cryptoRegistryUsable(Runnable touchRegistry) {
    try {
      touchRegistry.run();
      return true;
    } catch (RuntimeException | LinkageError e) {
      logger.fatal(
          "the crypto registry could not be built - redpanda cannot start (no node state was read"
              + " or written): {}",
          causeChain(e),
          e);
      return false;
    }
  }

  /** {@code e} and each of its causes, outermost first. */
  static String causeChain(Throwable e) {
    StringBuilder chain = new StringBuilder();
    Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
    for (Throwable t = e; t != null && seen.add(t); t = t.getCause()) {
      if (chain.length() > 0) {
        chain.append(" <- caused by ");
      }
      chain.append(t);
    }
    return chain.toString();
  }

  private static void startServer(ServerContext serverContext) {
    ConnectionHandler connectionHandler = new ConnectionHandler(serverContext, true);
    serverContext.setConnectionHandler(connectionHandler);
    int port = connectionHandler.bind();
    serverContext.setPort(port);
    serverContext.setLocalSettings(LocalSettings.load(serverContext.getPort()));
    serverContext.setNodeId(serverContext.getLocalSettings().getMyIdentity());
    serverContext.setNodeStore(NodeStore.buildWithDiskCache(serverContext));

    // Outbound Service V1 Init
    OutboundStore outboundStore = OutboundStore.forContext(serverContext);
    serverContext.setOutboundStore(outboundStore);
    serverContext.setOutboundService(new OutboundService(outboundStore));

    logger.info(
        "started node with KademliaId: "
            + serverContext.getOwnNodeId().toString()
            + " port: "
            + serverContext.getPort());

    Runtime.getRuntime()
        .addShutdownHook(
            new Thread() {

              @Override
              public void run() {
                final String orgName = Thread.currentThread().getName();
                Thread.currentThread().setName(orgName + " - shutdownhook");
                logger.info("started shutdownhook...");
                try {
                  Server.shutdown(serverContext);
                  logger.info("shutdownhook done");
                } finally {
                  // TD222: log4j's own shutdown hook is disabled in log4j2.xml, so the logging
                  // configuration stays alive for the whole shutdown (it used to be stopped ~2 ms
                  // into this hook, which swallowed every line Server.shutdown() logged). Stopping
                  // the context here, as the very last action, is what replaces it.
                  LogManager.shutdown();
                }
              }
            });

    // lets restart the server once in a while until we have stable releases...
    new ServerRestartJob(serverContext).start();

    ByteBufferPool.init();

    Server server = new Server(serverContext, connectionHandler);
    server.start();

    initServerNode(serverContext);

    Server.startUpRoutines(serverContext);

    Log.init(serverContext);

    startPermanentJobsWithServerContext(serverContext);
  }

  private static void initServerNode(ServerContext serverContext) {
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
    // evicts expired entries from KademliaSearchJob's static search blacklist, which is fed
    // from inbound (peer-controlled) search requests and would otherwise grow unboundedly
    new KademliaSearchJobHousekeeper(serverContext).start();
    new NodeInfoSetRefreshJob(serverContext).start();
    new NodeConnectionPointsSeenJob(serverContext).start();
    new UpTimeReporterJob(serverContext).start();
    new OutboundCleanupJob(serverContext).start();
    new OhAnnounceJob(serverContext).start();
    serverContext
        .getOutboundService()
        .setOhRegisteredListener(
            ohId -> OhAnnounceJob.announceNewRegistration(serverContext, ohId));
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
