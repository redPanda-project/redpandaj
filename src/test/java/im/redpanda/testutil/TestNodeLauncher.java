package im.redpanda.testutil;

import im.redpanda.core.LocalSettings;
import im.redpanda.core.OwnIdentityStartup;
import im.redpanda.core.PolicyStartup;
import im.redpanda.core.Server;
import im.redpanda.core.ServerContext;
import im.redpanda.core.UpdateStartup;
import im.redpanda.crypto.policy.TestRoots;
import im.redpanda.crypto.policy.TrustedRoot;
import im.redpanda.dht.KadRefreshJob;
import im.redpanda.mailbox.OhAnnounceJob;
import im.redpanda.mailbox.OutboundCleanupJob;
import im.redpanda.mailbox.OutboundService;
import im.redpanda.mailbox.OutboundStore;
import im.redpanda.ops.JobScheduler;
import im.redpanda.ops.Log;
import im.redpanda.ops.ServerRestartJob;
import im.redpanda.ops.Settings;
import im.redpanda.ops.UpTimeReporterJob;
import im.redpanda.ops.driver.SaveJobs;
import im.redpanda.routing.GMManagerCleanJobs;
import im.redpanda.routing.PeerPerformanceTestSchedulerJob;
import im.redpanda.routing.graph.Node;
import im.redpanda.routing.graph.NodeConnectionPointsSeenJob;
import im.redpanda.routing.graph.NodeInfoSetRefreshJob;
import im.redpanda.routing.graph.NodeStore;
import im.redpanda.routing.graph.NodeStoreMaintainJob;
import im.redpanda.transport.ByteBufferPool;
import im.redpanda.transport.ConnectionHandler;
import im.redpanda.transport.LinkStatusProbe;
import im.redpanda.transport.OutboundHandler;
import im.redpanda.transport.PeerJobs;
import im.redpanda.transport.RequestPeerListJob;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.Security;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import org.bouncycastle.jce.provider.BouncyCastleProvider;

/**
 * Lightweight launcher used only from E2E tests. It mirrors the application boot sequence without
 * the interactive console and accepts a simple "stop" command on stdin to trigger a graceful
 * shutdown.
 */
public final class TestNodeLauncher {

  /**
   * Names a {@link TestRoots} root ({@code testnet} or {@code production}) under which this node
   * takes updates in format v2. Only this class reads it.
   */
  public static final String UPDATE_ROOT_PROPERTY = "redpanda.e2e.updateRoot";

  private static final AtomicBoolean shuttingDown = new AtomicBoolean(false);

  private TestNodeLauncher() {}

  public static void main(String[] args) throws Exception {
    Security.addProvider(new BouncyCastleProvider());
    Path workDir = Path.of(System.getProperty("redpanda.workdir", ".")).toAbsolutePath();
    Files.createDirectories(workDir);
    System.setProperty("user.dir", workDir.toString());

    configureSettings();

    ServerContext serverContext = new ServerContext();
    ConnectionHandler connectionHandler = new ConnectionHandler(serverContext, true);
    serverContext.setConnectionHandler(connectionHandler);
    int port = connectionHandler.bind();
    serverContext.setPort(port);
    // property redpanda.protocol24 / REDPANDA_PROTOCOL24; off unless the test run sets it
    serverContext.setProtocol24(Settings.PROTOCOL_24);
    // as in App; redpanda.testRoot gives a test run its own root
    PolicyStartup.start(serverContext);
    UpdateStartup.start(serverContext);
    UpdateStartup.start(serverContext, testUpdateRoot());
    serverContext.setLocalSettings(LocalSettings.load(port));
    serverContext.setNodeId(serverContext.getLocalSettings().getMyIdentity());
    serverContext.setNodeStore(NodeStore.buildWithDiskCache(serverContext));

    // Outbound Service V1 Init
    OutboundStore outboundStore = OutboundStore.forContext(serverContext);
    serverContext.setOutboundStore(outboundStore);
    serverContext.setOutboundService(new OutboundService(outboundStore, serverContext));

    Runtime.getRuntime()
        .addShutdownHook(new Thread(() -> shutdown(serverContext, connectionHandler)));

    ByteBufferPool.init();

    Server server = new Server(serverContext, connectionHandler);
    server.start();

    initServerNode(serverContext);
    startRuntimeThreads(serverContext);
    Log.init(serverContext);
    startPermanentJobs(serverContext);

    Runnable ready =
        () ->
            System.out.println("NODE_READY port=" + port + " kad=" + serverContext.getOwnNodeId());
    if (serverContext.isProtocol24()) {
      // once the node has its key bundle and accepts connections
      connectionHandler.whenServing().thenRun(ready);
    } else {
      ready.run();
    }

    waitForStopSignal(
        serverContext, serverContext.isProtocol24() ? LinkStatusProbe.start(serverContext) : null);
    shutdown(serverContext, connectionHandler);
    System.exit(0);
  }

  private static Optional<TrustedRoot> testUpdateRoot() {
    String name = System.getProperty(UPDATE_ROOT_PROPERTY);
    if (name == null) {
      return Optional.empty();
    }
    TestRoots.TestRoot root =
        switch (name) {
          case "testnet" -> TestRoots.TESTNET;
          case "production" -> TestRoots.PRODUCTION;
          default -> throw new IllegalArgumentException("unknown test root " + name);
        };
    return Optional.of(new TrustedRoot(root.profile(), 1, new byte[1]));
  }

  private static void configureSettings() {
    Settings.knownNodes = parseKnownNodes(System.getProperty("redpanda.knownNodes", ""));
    Settings.MIN_CONNECTIONS = Integer.getInteger("redpanda.minConnections", 0);
    Settings.MAX_CONNECTIONS = Integer.getInteger("redpanda.maxConnections", 5);
    Settings.STD_PORT = Integer.getInteger("redpanda.stdPort", Settings.STD_PORT);
    Server.setShuttingDown(false);
  }

  private static String[] parseKnownNodes(String raw) {
    if (raw.trim().isEmpty()) {
      return new String[0];
    }
    return Arrays.stream(raw.split(","))
        .map(String::trim)
        .filter(s -> !s.isEmpty())
        .toArray(String[]::new);
  }

  private static void initServerNode(ServerContext serverContext) {
    // as in App: the graph and its jobs need node ids with keys, which protocol 24 lacks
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

  private static void startRuntimeThreads(ServerContext serverContext) {
    Settings.init(serverContext);

    if (Server.getOutboundHandler() == null) {
      Server.setOutboundHandler(new OutboundHandler(serverContext));
    }
    Server.getOutboundHandler().start();
    boolean graph = !serverContext.isProtocol24();
    if (graph) {
      new PeerPerformanceTestSchedulerJob(serverContext).start();
    }
    new RequestPeerListJob(serverContext).start();
    if (graph) {
      new NodeStoreMaintainJob(serverContext).start();
    }
  }

  private static void startPermanentJobs(ServerContext serverContext) {
    new PeerJobs(serverContext).start();
    new SaveJobs(serverContext).start();
    new GMManagerCleanJobs(serverContext).start();
    new KadRefreshJob(serverContext).start();
    if (!serverContext.isProtocol24()) {
      new NodeInfoSetRefreshJob(serverContext).start();
    }
    new NodeConnectionPointsSeenJob(serverContext).start();
    new UpTimeReporterJob(serverContext).start();
    new ServerRestartJob(serverContext).start();
    new OutboundCleanupJob(serverContext).start();
    OwnIdentityStartup.start(serverContext);
    if (serverContext.isProtocol24()) {
      new OhAnnounceJob(serverContext).start();
      serverContext
          .getOutboundService()
          .setOhRegisteredListener(
              ohId -> OhAnnounceJob.announceNewRegistration(serverContext, ohId));
    }
  }

  /**
   * Reads commands until {@code stop}; {@code peers} prints the connected peers, {@code links} the
   * state of protocol 24.
   */
  private static void waitForStopSignal(ServerContext serverContext, LinkStatusProbe probe)
      throws IOException {
    BufferedReader reader = new BufferedReader(new InputStreamReader(System.in));
    String line;
    while ((line = reader.readLine()) != null) {
      if ("stop".equalsIgnoreCase(line.trim())) {
        break;
      }
      if ("peers".equalsIgnoreCase(line.trim())) {
        System.out.println(connectedPeers(serverContext));
      }
      if ("links".equalsIgnoreCase(line.trim()) && probe != null) {
        System.out.println(linkStatus(serverContext, probe));
      }
    }
  }

  /**
   * {@code NODE_LINKS}, the policy epoch, the own bundle with its ONION suites and the links of
   * {@code probe}.
   */
  private static String linkStatus(ServerContext serverContext, LinkStatusProbe probe) {
    var bundle = Optional.ofNullable(serverContext.getOwnIdentity()).flatMap(i -> i.current());
    return "NODE_LINKS epoch="
        + serverContext.getNodePolicy().current().epoch()
        + " seq="
        + bundle.map(b -> b.content().seq()).orElse(0L)
        + " own="
        + bundle.map(b -> HexFormat.of().formatHex(b.fingerprint().bytes())).orElse("none")
        + " onion="
        + bundle
            .map(
                b ->
                    b.content().suites().stream()
                        .map(Object::toString)
                        .collect(Collectors.joining("+")))
            .orElse("none")
        + " "
        + probe.describe();
  }

  /** {@code NODE_PEERS} and, per connected peer, its id and an identity of the connection. */
  private static String connectedPeers(ServerContext serverContext) {
    return serverContext.getPeerList().snapshot().stream()
        .filter(peer -> peer.isConnected() && peer.getKademliaId() != null)
        .map(
            peer ->
                " " + peer.getKademliaId() + "@" + System.identityHashCode(peer.getSocketChannel()))
        .collect(Collectors.joining("", "NODE_PEERS", ""));
  }

  private static void shutdown(ServerContext serverContext, ConnectionHandler connectionHandler) {
    if (!shuttingDown.compareAndSet(false, true)) {
      return;
    }
    try {
      Server.setShuttingDown(true);
      ConnectionHandler.selector.wakeup();
      Server.shutdown(serverContext);
      // T150: the node cache expiry pool is per NodeStore now and dies with the store.
      shutdownJobScheduler();
      shutdownConnectionReaderPool();
      joinQuietly(connectionHandler, TimeUnit.SECONDS.toMillis(5));
      joinQuietly(Server.getOutboundHandler(), TimeUnit.SECONDS.toMillis(5));
    } catch (Throwable t) {
      t.printStackTrace();
    }
    System.out.println(
        "NODE_STOPPED kad=" + Objects.requireNonNullElse(serverContext.getOwnNodeId(), "unknown"));
  }

  private static void shutdownJobScheduler() {
    try {
      java.lang.reflect.Field field = JobScheduler.class.getDeclaredField("jobScheduler");
      field.setAccessible(true);
      JobScheduler scheduler = (JobScheduler) field.get(null);
      scheduler.shutdownNow();
    } catch (Exception e) {
      e.printStackTrace();
    }
  }

  private static void shutdownConnectionReaderPool() {
    try {
      im.redpanda.transport.ConnectionReaderThread.threadPool.shutdownNow();
    } catch (Throwable ignored) {
      // best effort shutdown only used in tests
    }
  }

  private static void joinQuietly(Thread thread, long timeoutMillis) {
    if (thread == null) {
      return;
    }
    try {
      thread.join(timeoutMillis);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}
