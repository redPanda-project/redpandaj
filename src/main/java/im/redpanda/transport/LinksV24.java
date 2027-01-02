package im.redpanda.transport;

import im.redpanda.core.NodePolicy;
import im.redpanda.core.ServerContext;
import im.redpanda.crypto.identity.BundleVerifier;
import im.redpanda.crypto.identity.Fingerprint;
import im.redpanda.crypto.identity.IdentitySpeaker;
import im.redpanda.crypto.identity.OwnIdentity;
import im.redpanda.crypto.policy.AppliedPolicy;
import im.redpanda.crypto.policy.PolicyResult;
import im.redpanda.crypto.suite.HandshakeLimits;
import im.redpanda.identity.crypt.SecureRandoms;
import im.redpanda.ops.SourceConcurrencyCap;
import im.redpanda.ops.SourceRateLimiter;
import im.redpanda.routing.graph.Node;
import im.redpanda.transport.v24.CommandV24;
import im.redpanda.transport.v24.HandshakeV24;
import im.redpanda.updater.UpdateExchangeV24;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.StandardSocketOptions;
import java.nio.channels.SocketChannel;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * All protocol-24 links of one node, with the worker threads that compute for them and the timer
 * that keeps them alive. Belongs to the {@link ConnectionHandler} and ends with it; exists only
 * with the protocol 24 switch on.
 *
 * <p>The node is ready once it has a crypto policy and a key bundle of its own. Until then it does
 * not dial and closes what it accepts. Its listening socket is not served before it has the bundle.
 */
final class LinksV24 {

  private static final Logger logger = LogManager.getLogger();

  /** A light client is pinged only after this long without a frame from it. */
  static final long CLIENT_PING_AFTER_NANOS = TimeUnit.SECONDS.toNanos(25);

  /** Length of the nonce of a hello. */
  private static final int NONCE_LENGTH = 32;

  /**
   * @param workers threads that parse and compute for accepted links that are not established
   * @param ownWorkers threads that do so for established and dialled links
   * @param clientWorkers threads that do so for established light clients
   * @param writeQueueBytes bytes one link may have waiting for the socket
   * @param tickMillis period of the timer; 0 for no timer
   * @param pingAfterMillis time without a PONG after which a node is pinged
   * @param pongTimeoutMillis a link without a frame from the other side for this long is closed
   * @param pingBurst PINGs of one connection answered at once; after them one a second
   */
  record Config(
      int workers,
      int ownWorkers,
      int clientWorkers,
      int writeQueueBytes,
      long tickMillis,
      long pingAfterMillis,
      long pongTimeoutMillis,
      int pingBurst) {

    static Config standard() {
      return new Config(
          Math.max(2, Runtime.getRuntime().availableProcessors() / 2),
          4,
          Math.max(4, Runtime.getRuntime().availableProcessors()),
          256 * 1024,
          250,
          1_000,
          65_000,
          10);
    }
  }

  private final ServerContext serverContext;
  private final ConnectionHandler connectionHandler;
  private final Supplier<Optional<HandshakeV24.Environment>> environment;
  private final Supplier<Optional<IdentitySpeaker>> speaker;
  private final Config config;
  private final LongSupplier nanoClock;

  private final Set<LinkV24> links = ConcurrentHashMap.newKeySet();

  /**
   * The workers for accepted links until they are established. Strangers can keep them busy, so the
   * links of this node and the established ones have threads of their own.
   */
  private final ThreadPoolExecutor workers;

  private final ThreadPoolExecutor ownWorkers;

  /** The workers for established light clients, so that they cannot delay the nodes. */
  private final ThreadPoolExecutor clientWorkers;

  private final NodeLinksV24 nodeLinks = new NodeLinksV24();

  private final ServicePeersV24 servicePeers;

  /** Null without a crypto policy. */
  private final PolicyExchangeV24 policyExchange;

  /** Null without a crypto policy. */
  private final BundleExchangeV24 bundleExchange;

  private final PeerListExchangeV24 peerLists;
  private final UpdateExchangeV24 updates;

  private final AddressBookV24 addresses;

  private final NeighborsV24 neighbors;

  /** Built on the first use, when the context of the node is complete. */
  private volatile CommandDispatcherV24 commands;

  /** The established accepted links of light clients. */
  private final SourceConcurrencyCap<LinkV24> lightClients = ConnectionHandler.newLightClientCap();

  private final ScheduledExecutorService timer;
  private volatile boolean stopped;

  /** Links closed for a new connection since the last summary line; selector thread only. */
  private long closedForRoomSinceLastLog;

  /** Reading of the clock at the last summary line; selector thread only. */
  private long lastRoomLogNanos;

  /** Whether a summary line was logged yet; selector thread only. */
  private boolean roomLogged;

  /** When the last warning about a missing common suite was written; guarded by this. */
  private long noSuiteWarnedNanos;

  /** Whether that warning was written yet; guarded by this. */
  private boolean noSuiteWarned;

  /** When the last warning about a suite on its way out was written; guarded by this. */
  private long sunsetWarnedNanos;

  /** Whether that warning was written yet; guarded by this. */
  private boolean sunsetWarned;

  /**
   * When the last warning about each pinned address was written; guarded by this. The pins are a
   * fixed list, which bounds it.
   */
  private final Map<InetSocketAddress, Long> pinWarnedNanos = new HashMap<>();

  /** When the last warning about a shared identity was written; guarded by this. */
  private long sharedIdentityWarnedNanos;

  /** Whether that warning was written yet; guarded by this. */
  private boolean sharedIdentityWarned;

  LinksV24(
      ServerContext serverContext,
      ConnectionHandler connectionHandler,
      Supplier<Optional<HandshakeV24.Environment>> environment,
      Supplier<Optional<IdentitySpeaker>> speaker,
      Config config,
      LongSupplier nanoClock) {
    this.serverContext = serverContext;
    this.connectionHandler = connectionHandler;
    this.environment = environment;
    this.speaker = speaker;
    this.config = config;
    this.nanoClock = nanoClock;
    this.workers = pool(config.workers(), "link24-worker-");
    this.ownWorkers = pool(config.ownWorkers(), "link24-own-");
    this.clientWorkers = pool(config.clientWorkers(), "link24-client-");
    this.servicePeers = new ServicePeersV24(serverContext, this);
    this.policyExchange = policyExchangeOf(serverContext);
    if (policyExchange != null) {
      policyExchange.start();
    }
    BundleVerifier bundles =
        serverContext.getNodePolicy() == null ? null : serverContext.getBundleVerifier();
    this.bundleExchange = bundles == null ? null : new BundleExchangeV24(this, bundles);
    this.neighbors =
        new NeighborsV24(
            nanoClock,
            () -> TimeUnit.MILLISECONDS.toHours(System.currentTimeMillis()),
            SecureRandoms.nextLong());
    this.addresses = new AddressBookV24(serverContext, nanoClock, this::isLinkedTo, neighbors);
    this.peerLists = new PeerListExchangeV24(this, addresses, bundleExchange);
    this.updates = new UpdateExchangeV24(serverContext, this::nanoTime);
    if (config.tickMillis() > 0) {
      this.timer = Executors.newSingleThreadScheduledExecutor(daemons("link24-timer-"));
      timer.scheduleWithFixedDelay(
          this::tick, config.tickMillis(), config.tickMillis(), TimeUnit.MILLISECONDS);
    } else {
      this.timer = null;
    }
  }

  /** The links of a node, with its policy, bundles and identity. */
  ServerContext serverContext() {
    return serverContext;
  }

  ConnectionHandler connectionHandler() {
    return connectionHandler;
  }

  static LinksV24 of(ServerContext serverContext, ConnectionHandler connectionHandler) {
    return of(serverContext, connectionHandler, Config.standard(), System::nanoTime);
  }

  /** As {@link #of(ServerContext, ConnectionHandler)}, with the clock and the timer of a test. */
  static LinksV24 of(
      ServerContext serverContext,
      ConnectionHandler connectionHandler,
      Config config,
      LongSupplier nanoClock) {
    if (serverContext.getNodePolicy() == null) {
      logger.error(
          "protocol 24 is on without a crypto policy: the node neither dials nor accepts links");
    }
    Supplier<Optional<HandshakeV24.Environment>> environment =
        environmentOf(serverContext, () -> SecureRandoms.randomBytes(NONCE_LENGTH));
    return new LinksV24(
        serverContext,
        connectionHandler,
        environment,
        () ->
            Optional.ofNullable(serverContext.getOwnIdentity())
                .flatMap(identity -> identity.speaker()),
        config,
        nanoClock);
  }

  private PolicyExchangeV24 policyExchangeOf(ServerContext context) {
    NodePolicy policy = context.getNodePolicy();
    BundleVerifier bundles = context.getBundleVerifier();
    if (policy == null || bundles == null) {
      return null;
    }
    return new PolicyExchangeV24(
        this,
        policy,
        bundles,
        () -> {
          OwnIdentity identity = context.getOwnIdentity();
          return identity != null && identity.isPublishedForCurrentPolicy();
        });
  }

  private static Supplier<Optional<HandshakeV24.Environment>> environmentOf(
      ServerContext serverContext, Supplier<byte[]> nonces) {
    if (serverContext.getNodePolicy() == null) {
      return Optional::empty;
    }
    NodePolicy policy = serverContext.getNodePolicy();
    BundleVerifier bundles = serverContext.getBundleVerifier();
    Optional<HandshakeV24.Environment> shared =
        Optional.of(
            new HandshakeV24.Environment(
                serverContext.getSuiteRegistry(), policiesOf(policy), bundles, nonces));
    return () -> shared;
  }

  static HandshakeV24.Policies policiesOf(NodePolicy policy) {
    return new HandshakeV24.Policies() {
      @Override
      public HandshakeV24.Held current() {
        AppliedPolicy current = policy.current();
        return new HandshakeV24.Held(current, current::signedPolicy);
      }

      @Override
      public PolicyResult accept(byte[] signedPolicy) {
        return policy.accept(signedPolicy);
      }
    };
  }

  private static ThreadPoolExecutor pool(int threads, String prefix) {
    ThreadPoolExecutor pool =
        new ThreadPoolExecutor(
            threads,
            threads,
            0,
            TimeUnit.MILLISECONDS,
            new LinkedBlockingQueue<>(),
            daemons(prefix));
    // all at once: no thread has to be started while a task of a link is handed over
    pool.prestartAllCoreThreads();
    return pool;
  }

  private static ThreadFactory daemons(String prefix) {
    AtomicInteger number = new AtomicInteger();
    return task -> {
      Thread thread = new Thread(task, prefix + number.incrementAndGet());
      thread.setDaemon(true);
      return thread;
    };
  }

  boolean ready() {
    return !stopped && environment.get().isPresent() && speaker.get().isPresent();
  }

  /**
   * Takes over an accepted connection, which counts against the cap on half-open handshakes until
   * it is authenticated. If the cap has room and the socket budget is full, one other connection
   * gives way, so a new connection never displaces more than one.
   *
   * @return false if it is not taken: the caller closes the channel
   */
  boolean accept(SocketChannel channel, InetAddress source, boolean budgetFull) throws IOException {
    if (!ready()) {
      return false;
    }
    int port = channel.socket().getPort();
    configure(channel);
    LinkV24 link = new LinkV24(this, channel, source, port);
    links.add(link);
    boolean registered = false;
    try {
      boolean gaveWay = connectionHandler.admitHalfOpen(source, link, false);
      if (budgetFull && !gaveWay) {
        makeRoom(source, link);
      }
      if (stopped) {
        return false;
      }
      link.register(false);
      registered = true;
    } finally {
      if (!registered) {
        link.close("could not register");
      }
      // a link closed before its admission would keep the slot for ever
      if (link.state() == LinkV24.State.CLOSED) {
        connectionHandler.releaseHalfOpen(link);
      }
    }
    return true;
  }

  /** Whether there is an established inbound link that can give way to a new connection. */
  boolean hasEstablishedInbound() {
    return links.stream().anyMatch(LinksV24::canGiveWay);
  }

  private static boolean canGiveWay(LinkV24 link) {
    return !link.isDialer() && link.isEstablished();
  }

  /** Makes room in the full socket budget for the connection that has just taken its slot. */
  private void makeRoom(InetAddress source, LinkV24 newcomer) {
    if (connectionHandler.evictOwnHalfOpenForRoom(source, newcomer)) {
      return;
    }
    int others = connectionHandler.halfOpenCount() - 1;
    if (others > 0
        && (others >= ConnectionHandler.INBOUND_HALF_OPEN_BEFORE_ESTABLISHED
            || !hasEstablishedInbound())
        && connectionHandler.evictHalfOpenForRoom(source, newcomer)) {
      return;
    }
    linkToCloseForRoom()
        .ifPresent(
            link -> {
              link.close("made room for a new connection");
              noteClosedForRoom();
            });
  }

  /**
   * The established inbound link to close for a new connection. A node that is wanted as a
   * neighbour or proven goes last, one that is neither first. Then the links of the /48s that have
   * the most of them count (an IPv4 address is its own group, {@link
   * SourceRateLimiter#aggregateOf}), among those the links of the sources with the most (address or
   * /64, {@link SourceRateLimiter#sourceOf}), then a light client goes before a node, then the
   * oldest.
   */
  private Optional<LinkV24> linkToCloseForRoom() {
    List<LinkV24> inbound = links.stream().filter(LinksV24::canGiveWay).toList();
    Map<String, Integer> perAggregate = new HashMap<>();
    Map<SourceRateLimiter.Source, Integer> perSource = new HashMap<>();
    for (LinkV24 link : inbound) {
      perAggregate.merge(link.aggregate(), 1, Integer::sum);
      perSource.merge(link.source(), 1, Integer::sum);
    }
    // once for each link, not for each comparison
    Map<LinkV24, Integer> ranks = new HashMap<>();
    inbound.forEach(link -> ranks.put(link, neighbourRank(link)));
    long now = nanoClock.getAsLong();
    return inbound.stream()
        .max(
            Comparator.<LinkV24>comparingInt(ranks::get)
                .thenComparingInt(link -> perAggregate.get(link.aggregate()))
                .thenComparingInt(link -> perSource.get(link.source()))
                .thenComparing(LinkV24::isLightClient)
                .thenComparingLong(link -> now - link.createdNanos()));
  }

  /** 0 for a wanted or proven node, 2 for a node that is neither, 1 for all else. */
  private int neighbourRank(LinkV24 link) {
    Fingerprint node = link.node();
    if (link.isLightClient() || node == null) {
      return 1;
    }
    if (neighbors.wanted(node) || neighbors.proven(node)) {
      return 0;
    }
    return neighbors.expendable(node) ? 2 : 1;
  }

  /** The nodes with a live link, with the ip of that link. */
  Map<Fingerprint, String> linkedNodes() {
    Map<Fingerprint, String> linked = new HashMap<>();
    for (LinkV24 link : links) {
      Fingerprint node = link.node();
      if (node != null && link.isEstablished() && !link.isLightClient() && isAliveTo(node)) {
        linked.put(node, link.ip());
      }
    }
    return linked;
  }

  /** Closes a dialled link whose node has not been wanted for long, at most one. */
  void closeOneUnwanted() {
    neighbors
        .toClose(dialledNodes())
        .ifPresent(
            node ->
                links.stream()
                    .filter(link -> link.isDialer() && node.equals(link.node()))
                    .forEach(link -> link.close("not one of the chosen neighbours")));
  }

  /** The nodes with an established link that this node has dialled. */
  Set<Fingerprint> dialledNodes() {
    return links.stream()
        .filter(link -> link.isDialer() && link.isEstablished() && link.node() != null)
        .map(LinkV24::node)
        .collect(Collectors.toSet());
  }

  NeighborsV24 neighbors() {
    return neighbors;
  }

  /**
   * Counts a link closed for a new connection and logs a summary at most once per {@link
   * ConnectionHandler#INBOUND_HANDSHAKE_REJECT_LOG_INTERVAL_MS}: the first one right away, later
   * ones with the next one after the interval has passed.
   */
  private void noteClosedForRoom() {
    closedForRoomSinceLastLog++;
    long now = nanoClock.getAsLong();
    if (roomLogged
        && now - lastRoomLogNanos
            < TimeUnit.MILLISECONDS.toNanos(
                ConnectionHandler.INBOUND_HANDSHAKE_REJECT_LOG_INTERVAL_MS)) {
      return;
    }
    logger.warn(
        "inbound socket budget full: closed {} established inbound link(s) for new connections"
            + " since the last report",
        closedForRoomSinceLastLog);
    closedForRoomSinceLastLog = 0;
    lastRoomLogNanos = now;
    roomLogged = true;
  }

  /**
   * Dials a peer that {@link OutboundHandler#claimForDial} has marked. The peer holds the link from
   * here until the link closes; it stays "connecting" until the link is established.
   *
   * @return false if no connection could be started; the peer is not connecting any more then
   */
  boolean dial(Peer peer) {
    SocketChannel channel = null;
    LinkV24 link = null;
    boolean started = false;
    try {
      channel = SocketChannel.open();
      configure(channel);
      // read once: the pin is looked up for the very address that is connected to
      String ip = peer.ip;
      int port = peer.port;
      InetSocketAddress address = new InetSocketAddress(ip, port);
      boolean connected = channel.connect(address);
      SeedPins.Pin pin =
          serverContext
              .getSeedPins()
              .at(address)
              .map(expected -> new SeedPins.Pin(address, expected))
              .orElse(null);
      link = new LinkV24(this, channel, peer, ip, port, pin);
      links.add(link);
      // after the add: stop() closes what it sees, this sees that it has stopped
      if (stopped) {
        return false;
      }
      peer.writeBufferLock.lock();
      try {
        // a disconnect since the claim ends the attempt
        // so does a link that has closed meanwhile: it would not release the peer any more
        if (!peer.isConnecting || peer.linkV24 != null || link.state() == LinkV24.State.CLOSED) {
          return false;
        }
        peer.linkV24 = link;
      } finally {
        peer.writeBufferLock.unlock();
      }
      link.register(!connected);
      started = true;
      return true;
    } catch (IOException | RuntimeException e) {
      logger.debug("could not dial {}:{}: {}", peer.ip, peer.port, e.toString());
      return false;
    } finally {
      if (!started) {
        giveUpDial(peer, link, channel);
      }
    }
  }

  /**
   * A handshake step is several frames, each written for itself; without {@code TCP_NODELAY} the
   * later ones wait for the acknowledgement of the first, which the other side delays.
   */
  private static void configure(SocketChannel channel) throws IOException {
    channel.configureBlocking(false);
    channel.setOption(StandardSocketOptions.TCP_NODELAY, true);
  }

  private void giveUpDial(Peer peer, LinkV24 link, SocketChannel channel) {
    if (link != null) {
      link.close("dial failed");
    } else if (channel != null) {
      try {
        channel.close();
      } catch (IOException e) {
        logger.debug("could not close a failed dial", e);
      }
    }
    peer.writeBufferLock.lock();
    try {
      if (peer.linkV24 == null) {
        peer.isConnecting = false;
      }
    } finally {
      peer.writeBufferLock.unlock();
    }
  }

  /** Ends every handshake that is past its deadline. */
  void expireStale() {
    long now = nanoClock.getAsLong();
    for (LinkV24 link : links) {
      expireIfPastDeadline(link, now);
    }
  }

  private static void expireIfPastDeadline(LinkV24 link, long now) {
    if (now - link.createdNanos()
        > TimeUnit.SECONDS.toNanos(HandshakeLimits.STANDARD.deadlineSeconds())) {
      link.expire();
    }
  }

  /**
   * One round of the timer: the handshake deadline and the liveness of every link, and what the
   * exchange of the crypto policy has due.
   */
  void tick() {
    long now = nanoClock.getAsLong();
    // the bundle alone: a node without a crypto policy serves its socket too, and closes on accept
    try {
      if (!connectionHandler.whenServing().isDone() && speaker.get().isPresent()) {
        connectionHandler.serveListeningSocket();
      }
    } catch (Throwable e) {
      logger.warn("protocol 24 timer failed for the listening socket", e);
    }
    for (LinkV24 link : links) {
      try {
        // here too, so that the deadline does not depend on the pace of PeerJobs
        expireIfPastDeadline(link, now);
        link.tick(now);
      } catch (Throwable e) {
        // the timer must go on for the other links; a task that throws is never run again
        logger.warn("protocol 24 timer failed for a link", e);
      }
    }
    if (policyExchange != null) {
      try {
        policyExchange.tick(now);
      } catch (Throwable e) {
        logger.warn("protocol 24 timer failed for the crypto policy", e);
      }
    }
    try {
      peerLists.tick(now);
    } catch (Throwable e) {
      logger.warn("protocol 24 timer failed for the dial backs", e);
    }
    try {
      neighbors.tick(() -> linkedNodes().keySet());
    } catch (Throwable e) {
      logger.warn("protocol 24 timer failed for the neighbour records", e);
    }
    try {
      updates.tick();
    } catch (Throwable e) {
      logger.warn("protocol 24 timer failed for the updates", e);
    }
    if (bundleExchange != null) {
      try {
        bundleExchange.tick(now);
      } catch (Throwable e) {
        logger.warn("protocol 24 timer failed for the key bundles", e);
      }
    }
  }

  /** Closes every link and ends the threads. */
  void stop() {
    stopped = true;
    if (timer != null) {
      timer.shutdownNow();
    }
    links.forEach(link -> link.close("node stops"));
    peerLists.stop();
    // without the timer nothing moves an open search on
    if (bundleExchange != null) {
      bundleExchange.stop();
    }
    workers.shutdown();
    ownWorkers.shutdown();
    clientWorkers.shutdown();
  }

  // ---------------------------------------------------------------------------------------------
  // for the links

  /**
   * Runs a task of a link. The queues have no bound of their own. A link has one task in them at
   * most, but a closed link leaves the socket budget at once while its last task stays queued and
   * holds it, so under a flood of short connections the queue grows with their rate and the waiting
   * time. Such a task returns at once.
   *
   * @param own whether the link is dialled or has been established
   * @return false if the workers are stopped and the task will not run
   */
  boolean execute(boolean own, Runnable task) {
    try {
      (own ? ownWorkers : workers).execute(task);
      return true;
    } catch (RejectedExecutionException e) {
      // only after stop(), which has closed every link first
      logger.debug("task dropped: the link workers are stopped");
      return false;
    }
  }

  /** As {@link #execute} for a task of an established light client. */
  boolean executeLightClient(Runnable task) {
    try {
      clientWorkers.execute(task);
      return true;
    } catch (RejectedExecutionException e) {
      logger.debug("task dropped: the link workers are stopped");
      return false;
    }
  }

  /** The handlers of the commands. */
  CommandDispatcherV24 commands() {
    CommandDispatcherV24 current = commands;
    if (current == null) {
      synchronized (this) {
        if (commands == null) {
          CommandDispatcherV24 built = new CommandDispatcherV24(serverContext);
          if (policyExchange != null) {
            policyExchange.register(built);
          }
          if (bundleExchange != null) {
            bundleExchange.register(built);
          }
          peerLists.register(built);
          registerUpdates(built);
          commands = built;
        }
        current = commands;
      }
    }
    return current;
  }

  /** The update commands come from nodes only; a light client's are skipped before. */
  private void registerUpdates(CommandDispatcherV24 built) {
    built.register(
        CommandV24.UPDATE_V2_OFFER,
        null,
        command -> skippedUnless(updates.offered(command.answer(), command.body()), command));
    built.register(
        CommandV24.UPDATE_V2_REQUEST,
        null,
        command -> skippedUnless(updates.requested(command.answer(), command.body()), command));
    built.register(
        CommandV24.UPDATE_V2_ANSWER,
        null,
        command -> skippedUnless(updates.received(command.answer(), command.body()), command));
  }

  private static void skippedUnless(boolean taken, CommandDispatcherV24.Request command) {
    if (!taken) {
      command.link().countSkipped();
    }
  }

  /** The link has shown that the other side takes services. */
  void attach(LinkV24 link) {
    if (bundleExchange != null) {
      bundleExchange.attached(link);
    }
    servicePeers.attach(link);
    if (link.isDuplicate()) {
      return;
    }
    if (policyExchange != null) {
      policyExchange.attached(link);
    }
    peerLists.attached(link);
    Peer answer = link.answerPeer();
    if (answer != null && !link.isLightClient()) {
      updates.attached(answer);
    }
  }

  PeerListExchangeV24 peerLists() {
    return peerLists;
  }

  AddressBookV24 addresses() {
    return addresses;
  }

  /** Null without a crypto policy. */
  BundleExchangeV24 bundleExchange() {
    return bundleExchange;
  }

  /** Whether a dial refused for bundle, suite or policy does not count as failed now. */
  boolean inPolicyGrace() {
    return policyExchange != null && policyExchange.inGrace();
  }

  /** Null without a crypto policy. */
  PolicyExchangeV24 policyExchange() {
    return policyExchange;
  }

  /**
   * The other side delivered a policy that is at fault: the link is closed, the source of an
   * accepted one pays for it, and a dialled one counts as a failed dial. Held in memory only.
   */
  void penalizePolicy(LinkV24 link) {
    if (link.isDialer()) {
      // such a link does not keep its address in the list
      link.markAtFault();
      OutboundHandler.countFailedDial(link.dialedPeer(), link.dialAttempts(), nanoTime());
    } else {
      failedHandshake(link);
    }
    link.close("delivered a policy that is at fault");
    if (link.isDialer()) {
      // the link may have ended before the fault was found
      link.dialedPeer().forgetLinkedV24();
    }
  }

  ServicePeersV24 servicePeers() {
    return servicePeers;
  }

  /** Closes every link to this node. */
  void closeLinksTo(Fingerprint node, String reason) {
    links.stream().filter(link -> node.equals(link.node())).forEach(link -> link.close(reason));
  }

  /**
   * Reserves a dialled link for its node, see {@link NodeLinksV24#reserve}.
   *
   * @return false if the link is one too many
   */
  boolean reserve(LinkV24 link, Fingerprint node) {
    boolean reserved = nodeLinks.reserve(link, node, nanoTime());
    // closed meanwhile: its removal may have passed and would not come again
    if (link.state() == LinkV24.State.CLOSED) {
      nodeLinks.remove(link, node);
    }
    return reserved;
  }

  /**
   * Books an established link and closes what is one too many.
   *
   * @param own the fingerprint of this node
   */
  void authenticated(LinkV24 link, Fingerprint own) {
    connectionHandler.releaseHalfOpen(link);
    if (!link.isLightClient()) {
      NodeLinksV24.Decision decision = nodeLinks.establish(link, own, link.node(), nanoTime());
      // closed meanwhile: its removal may have passed and would not come again
      if (link.state() == LinkV24.State.CLOSED) {
        nodeLinks.remove(link, link.node());
      }
      decision.losers().forEach(loser -> loser.close("another link to this node"));
      if (decision.replacedOften()) {
        reportSharedIdentity(link.node());
      }
      return;
    }
    if (link.isDialer()) {
      return;
    }
    lightClients
        .acquire(link.address(), link)
        .ifPresent(oldest -> oldest.close("made room for a newer light client"));
    // closed meanwhile: its removal may have passed and would not come again
    if (link.state() == LinkV24.State.CLOSED) {
      lightClients.release(link);
    }
  }

  /** The source of an accepted link pays for a handshake its messages have failed. */
  void failedHandshake(LinkV24 link) {
    connectionHandler.chargeInbound(link.address());
  }

  void removed(LinkV24 link) {
    links.remove(link);
    connectionHandler.releaseHalfOpen(link);
    lightClients.release(link);
    if (link.node() != null) {
      nodeLinks.remove(link, link.node());
    }
    servicePeers.detach(link);
    if (link.answerPeer() != null) {
      updates.closed(link.answerPeer());
    }
  }

  /** See {@link NodeLinksV24#isLinked}; such a node is not dialled. */
  boolean isLinkedTo(Fingerprint node) {
    return nodeLinks.isLinked(node, nanoTime());
  }

  /** See {@link NodeLinksV24#isAlive}; such a node counts as a connection. */
  boolean isAliveTo(Fingerprint node) {
    return nodeLinks.isAlive(node, nanoTime());
  }

  /** Whether there is an established link to this node, other than {@code except}. */
  boolean isEstablishedTo(Fingerprint node, LinkV24 except) {
    return nodeLinks.isEstablished(node, except);
  }

  /** Links in the books of {@link NodeLinksV24}. */
  int bookedNodeLinks() {
    return nodeLinks.size();
  }

  /** The address answered: it is confirmed, and the failed attempts counted for it are gone. */
  void dialSucceeded(Peer peer, String ip, int port) {
    if (serverContext.getNodeStore() == null || peer.getKademliaId() == null) {
      return;
    }
    Node node = Node.getByKademliaId(serverContext, peer.getKademliaId());
    if (node != null) {
      node.seen(ip, port, true);
    }
  }

  /** See {@link OutboundHandler#takeBackDialAttempt}. */
  void takeBackDialAttempt(Peer peer) {
    OutboundHandler.takeBackDialAttempt(serverContext, peer);
  }

  /** A handshake found no common suite and no newer policy: one warning a minute at most. */
  synchronized void reportNoCommonSuite() {
    long now = nanoTime();
    if (noSuiteWarned && now - noSuiteWarnedNanos < TimeUnit.MINUTES.toNanos(1)) {
      return;
    }
    noSuiteWarned = true;
    noSuiteWarnedNanos = now;
    logger.warn(
        "protocol 24: no suite in common with another node or client, and no newer crypto policy"
            + " came of it; the connection is closed");
  }

  /** A link has come up over a suite on its way out: one warning a minute at most. */
  synchronized void reportSunsetSuite(String ip, int port, String suite) {
    long now = nanoTime();
    if (sunsetWarned && now - sunsetWarnedNanos < TimeUnit.MINUTES.toNanos(1)) {
      return;
    }
    sunsetWarned = true;
    sunsetWarnedNanos = now;
    logger.warn(
        "protocol 24: the link with {}:{} uses the suite {}, which the crypto policy has as SUNSET",
        ip,
        port,
        suite);
  }

  /**
   * A node at a pinned address has named another identity: one warning a minute at most for each
   * pinned address.
   */
  synchronized void reportPinMismatch(String ip, int port, SeedPins.Pin pin, Fingerprint found) {
    long now = nanoTime();
    Long warned = pinWarnedNanos.get(pin.address());
    if (warned != null && now - warned < TimeUnit.MINUTES.toNanos(1)) {
      return;
    }
    pinWarnedNanos.put(pin.address(), now);
    logger.warn(
        "protocol 24: the node at {}:{} is not the pinned one (pinned {}, found {}); the connection"
            + " is closed",
        ip,
        port,
        pin.fingerprint(),
        found);
  }

  /** Connections of one identity keep replacing each other: one warning a minute at most. */
  private synchronized void reportSharedIdentity(Fingerprint node) {
    long now = nanoTime();
    if (sharedIdentityWarned && now - sharedIdentityWarnedNanos < TimeUnit.MINUTES.toNanos(1)) {
      return;
    }
    sharedIdentityWarned = true;
    sharedIdentityWarnedNanos = now;
    logger.warn(
        "protocol 24: connections of the node {} keep replacing each other; two running nodes may"
            + " use one identity",
        node);
  }

  /** Drops a peer whose address led back to this node. */
  void forget(Peer peer) {
    addresses.ownAddress(peer.ip, peer.port);
    serverContext.getPeerList().removeExact(peer);
  }

  Optional<HandshakeV24.Environment> environment() {
    return environment.get();
  }

  Optional<IdentitySpeaker> speaker() {
    return speaker.get();
  }

  int listenPort() {
    // 0 says that there is nothing to dial
    return serverContext.isHidden() ? 0 : Math.max(0, serverContext.getPort());
  }

  long nanoTime() {
    return nanoClock.getAsLong();
  }

  int writeQueueLimit() {
    return config.writeQueueBytes();
  }

  long pingAfterNanos() {
    return TimeUnit.MILLISECONDS.toNanos(config.pingAfterMillis());
  }

  int pingBurst() {
    return config.pingBurst();
  }

  long pongTimeoutNanos() {
    return TimeUnit.MILLISECONDS.toNanos(config.pongTimeoutMillis());
  }

  List<LinkV24> links() {
    return List.copyOf(links);
  }

  int workerThreads() {
    return workers.getPoolSize();
  }

  /** Light-client links waiting for a worker. */
  int waitingClientLinks() {
    return clientWorkers.getQueue().size();
  }

  /** Links waiting for a worker. */
  int waitingLinks() {
    return workers.getQueue().size() + ownWorkers.getQueue().size();
  }

  /** Established light-client links that count against their cap. */
  int lightClientCount() {
    return lightClients.openHandles();
  }

  boolean isTerminated() {
    return workers.isTerminated()
        && ownWorkers.isTerminated()
        && clientWorkers.isTerminated()
        && (timer == null || timer.isTerminated());
  }
}
