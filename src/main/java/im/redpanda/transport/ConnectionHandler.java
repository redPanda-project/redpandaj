/*
 * To change this license header, choose License Headers in Project Properties.
 * To change this template file, choose Tools | Templates
 * and open the template in the editor.
 */
package im.redpanda.transport;

import im.redpanda.core.Command;
import im.redpanda.core.Server;
import im.redpanda.core.ServerContext;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.NodeId;
import im.redpanda.identity.crypt.Utils;
import im.redpanda.ops.Log;
import im.redpanda.ops.ProcessRestart;
import im.redpanda.ops.Settings;
import im.redpanda.ops.SourceConcurrencyCap;
import im.redpanda.ops.SourceRateLimiter;
import im.redpanda.routing.graph.Node;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.CancelledKeyException;
import java.nio.channels.Channel;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.LongSupplier;
import java.util.logging.Level;
import java.util.logging.Logger;
import lombok.Getter;
import org.apache.logging.log4j.LogManager;

/**
 * @author robin
 */
public class ConnectionHandler extends Thread {

  private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger();

  /** The selector of this node; a handler which cannot open one is not built. */
  public Selector selector;

  public final ReentrantLock selectorLock = new ReentrantLock();

  /**
   * Upper bound for {@link #parsePlaintextHandshakeCommands}: the plaintext phase only ever carries
   * REQUEST_PUBLIC_KEY, SEND_PUBLIC_KEY and ACTIVATE_ENCRYPTION.
   */
  static final int MAX_PLAINTEXT_HANDSHAKE_COMMANDS_PER_READ = 3;

  /** Longest plaintext handshake command: SEND_PUBLIC_KEY plus its 64-byte key export. */
  static final int MAX_PLAINTEXT_HANDSHAKE_COMMAND_LEN = 1 + NodeId.PUBLIC_KEYLEN;

  /**
   * How long {@link #setupConnection} waits for the peer list write lock before it gives up on this
   * one connection (T87). Far longer than any legitimate hold — the list is only ever iterated or
   * snapshotted under it — so a timeout means something is stuck, and the selector thread must not
   * be the one that waits it out.
   */
  static final long PEERLIST_LOCK_TIMEOUT_MS = 5000;

  /**
   * Burst of the per-source limit on inbound connections (T211): how many connections one source
   * address may open at once before {@link #INBOUND_HANDSHAKE_REFILL_PER_SECOND} paces it. A source
   * is an IPv4 address or an IPv6 /64, see {@link SourceRateLimiter}.
   *
   * <p>Below {@link Settings#MAX_INBOUND_CONNECTIONS} (200), so one source alone cannot take the
   * whole global socket budget. Legitimate use must still never notice it. Measured demand: in the
   * local lab (5 nodes and 2 apps, all connecting from 127.0.0.1) a node accepts at most 6
   * connections a minute, about 20 a minute across the network; an app reconnects to a node about
   * once every 10 to 30 seconds and backs off 2, 4, 8, 16, then 30 seconds after a closed socket. A
   * restart of this node brings back everyone at once: the whole lab is a few dozen connections
   * from 127.0.0.1, and a carrier NAT with about 20 devices behind one address that all reconnect
   * together also stays well inside 64.
   */
  static final int INBOUND_HANDSHAKE_BURST = 64;

  /**
   * Sustained rate of the per-source limit on inbound connections (T211), in connections per second
   * per source; the bucket of a source that used its whole burst is full again after 32 seconds.
   *
   * <p>Two per second is 120 a minute from one address: 20 times the at most 6 a minute a node
   * accepts in the local lab from 127.0.0.1, and enough for about 20 to 40 devices behind one NAT
   * that each reconnect every 10 to 30 seconds (see {@link #INBOUND_HANDSHAKE_BURST}).
   */
  static final double INBOUND_HANDSHAKE_REFILL_PER_SECOND = 2;

  /**
   * Burst of the per-/48 aggregate of the per-source limit on inbound connections (T211): all IPv6
   * /64s of one /48 together may open this many connections at once, each still within its own
   * {@link #INBOUND_HANDSHAKE_BURST}; IPv4 sources have no aggregate. See {@link
   * SourceRateLimiter}.
   *
   * <p>Below {@link Settings#MAX_INBOUND_CONNECTIONS} (200) like the burst of a single source: a
   * /48 is easy to get (a tunnel broker hands one out for free), so one /48 alone must not be able
   * to take the whole global socket budget either. Two full /64 bursts at once.
   */
  static final int INBOUND_HANDSHAKE_AGGREGATE_BURST = 128;

  /**
   * Sustained rate of the per-/48 aggregate (T211), in connections per second for all /64s of one
   * /48 together: eight times {@link #INBOUND_HANDSHAKE_REFILL_PER_SECOND}.
   *
   * <p>A trade-off between the bound on one /48 and the room left to the other /64s that share it
   * (homes with a /56 each, or a mobile pool with a /64 per device, put many unrelated users into
   * one /48). A higher rate lets more of one /48 through, a lower one lets a single user who
   * rotates through the /64s of the /48 crowd out the others. 16 per second is about 960 a minute:
   * enough for several hundred apps in one /48 that each reconnect every 10 to 30 seconds, and a
   * neighbour still gets through while someone else in the same /48 keeps 8 connections a second
   * going. The remaining risk is accepted: whoever sends more than this rate from one /48 does
   * crowd out the others of that /48, and whoever holds many /48s (a /44 or larger) gets this burst
   * and rate once per /48, which no limit per source can prevent.
   */
  static final double INBOUND_HANDSHAKE_AGGREGATE_REFILL_PER_SECOND = 16;

  /**
   * How many sources the per-source limit on inbound connections keeps track of (T211). Far above
   * the number of sources that can hold a connection at the same time ({@link
   * Settings#MAX_INBOUND_CONNECTIONS}); a bucket is a few dozen bytes, so the table stays well
   * below a megabyte. The /48 aggregates are bounded by the same number. When a table is full, the
   * limiter drops full buckets and then the fullest ones, see {@link SourceRateLimiter}.
   */
  static final int INBOUND_HANDSHAKE_MAX_TRACKED_SOURCES = 4096;

  /**
   * At most one log line per this interval summarizes the connections the per-source limit closed
   * (T211), so a source that keeps hitting the limit cannot fill the log. The same interval paces
   * the summary of handshakes closed by the cap on half-open handshakes.
   */
  static final long INBOUND_HANDSHAKE_REJECT_LOG_INTERVAL_MS = 60_000;

  /**
   * How many inbound handshakes one IPv4 address (or an IPv6 form that carries one, see {@link
   * SourceRateLimiter#sourceOf}) may have half-open at the same time (T211). A handshake is
   * half-open from {@code accept()} until it completes or ends; when an address that already has
   * this many accepts another connection, its oldest half-open handshake is closed without an
   * answer and the new one goes on. See {@link SourceConcurrencyCap}.
   *
   * <p>The per-source rate limit bounds how fast a source opens connections, not how many it holds:
   * a handshake that never answers stays open until the reaper in {@code PeerJobs} closes it, 10 to
   * 15 seconds later. At the sustained rate of {@link #INBOUND_HANDSHAKE_REFILL_PER_SECOND} (2 a
   * second) one address therefore holds 20 to 30 half-open handshakes, below the cap; it reaches 32
   * only with a burst out of {@link #INBOUND_HANDSHAKE_BURST}, and then the cap is what bounds it.
   *
   * <p>What the per-key caps guarantee for {@link Settings#MAX_INBOUND_CONNECTIONS} (200, refused
   * at {@code >=}): that budget counts every selector key, the server socket and up to {@link
   * Settings#MAX_CONNECTIONS} (50) of the node's own peer connections included, so about 149 keys
   * are left for half-open handshakes and light clients. One source alone (32 for an address, 48
   * for a /48) cannot use them up, nor can four addresses (128). Five addresses or four /48s can;
   * for that case the budget does not refuse while an inbound handshake is half-open: a new
   * connection the per-source limit grants takes the place of the oldest half-open handshake of all
   * sources (see {@code setupAcceptedChannel}).
   *
   * <p>Legitimate use stays far below it. Measured demand: in the local lab (5 nodes and 2 apps,
   * all connecting from 127.0.0.1) a node accepts at most 6 connections a minute, about 20 a minute
   * across the network, and a handshake completes within milliseconds; a node never has more than
   * its 6 lab neighbours half-open from 127.0.0.1, even right after a restart. A restart storm of,
   * say, 40 apps behind one NAT is within {@link #INBOUND_HANDSHAKE_BURST}, and their handshakes
   * complete in well under a second, so they are not all half-open at the same moment; should more
   * than 32 of them be, the oldest ones are closed and reconnect after their backoff.
   */
  static final int INBOUND_HALF_OPEN_PER_IPV4 = 32;

  /**
   * How many inbound handshakes all native IPv6 addresses of one /48 together may have half-open at
   * the same time (T211); see {@link #INBOUND_HALF_OPEN_PER_IPV4}.
   *
   * <p>Without it one /48 that rotates through its /64s at the full {@link
   * #INBOUND_HANDSHAKE_AGGREGATE_REFILL_PER_SECOND} (16 a second) and never answers holds 160 to
   * 240 half-open handshakes, the whole of {@link Settings#MAX_INBOUND_CONNECTIONS} (200). With the
   * cap it holds at most 48, at the sustained rate as well as in a burst; for several /48s see
   * {@link #INBOUND_HALF_OPEN_PER_IPV4}. More than for one IPv4 address because a /48 is shared by
   * many subscribers (homes with a /56 each, a mobile pool with a /64 per device); still far above
   * the handful of handshakes that are half-open at once at the measured demand.
   */
  static final int INBOUND_HALF_OPEN_PER_IPV6_48 = 48;

  /**
   * Protocol 24: how many inbound handshakes one native IPv6 /64 may have half-open at the same
   * time; an IPv4 address and a /48 keep {@link #INBOUND_HALF_OPEN_PER_IPV4} and {@link
   * #INBOUND_HALF_OPEN_PER_IPV6_48}. A /64 is one subscriber, as an IPv4 address is.
   */
  static final int INBOUND_HALF_OPEN_V24_PER_IPV6_64 = 32;

  /**
   * Protocol 24: how many inbound handshakes all sources together may have half-open. Each can make
   * this node hold several hundred kilobytes before it is authenticated; this bounds their sum.
   * Below {@link Settings#MAX_INBOUND_CONNECTIONS_V24} (400), so that established links keep room.
   */
  static final int INBOUND_HALF_OPEN_V24_TOTAL = 128;

  /**
   * Protocol 24: with the inbound socket budget full, a half-open handshake gives way to a new
   * connection only from this many on; below it an established inbound link does. New connections
   * therefore always have at least this many places, and at one moment connections that are never
   * authenticated keep established links out of at most this many of them. It does not bound how
   * many links they close over time. Before any of this, the new connection's own source or /48
   * gives way once it has several half-open handshakes, see {@link
   * #INBOUND_OWN_HALF_OPEN_OF_SOURCE_TO_GIVE_WAY}.
   */
  static final int INBOUND_HALF_OPEN_BEFORE_ESTABLISHED = 64;

  /**
   * Protocol 24, with the inbound socket budget full: a source that has this many other half-open
   * handshakes gives up its oldest one for its new connection. Below it, handshakes that honest
   * clients behind one address run at the same time do not close each other; from it on, one source
   * does not close an established link per socket.
   */
  static final int INBOUND_OWN_HALF_OPEN_OF_SOURCE_TO_GIVE_WAY = 4;

  /**
   * Like {@link #INBOUND_OWN_HALF_OPEN_OF_SOURCE_TO_GIVE_WAY}, for all sources of one /48 together:
   * from this many other half-open handshakes on, the source with the most of them gives up its
   * oldest one. More because a /48 is shared by many subscribers.
   */
  static final int INBOUND_OWN_HALF_OPEN_OF_SLASH48_TO_GIVE_WAY = 8;

  /**
   * Protocol 24: established light-client links of one IPv4 address. Light clients need no
   * identity, so only their number bounds them; far more than the apps behind one NAT need.
   */
  static final int INBOUND_LIGHT_CLIENTS_PER_IPV4 = 64;

  /** Protocol 24: established light-client links of one native IPv6 /64, as for an IPv4 address. */
  static final int INBOUND_LIGHT_CLIENTS_PER_IPV6_64 = 64;

  /** Protocol 24: established light-client links of one /48, which many subscribers share. */
  static final int INBOUND_LIGHT_CLIENTS_PER_IPV6_48 = 96;

  /**
   * Protocol 24: established light-client links of all sources together; the rest of {@link
   * Settings#MAX_INBOUND_CONNECTIONS_V24} (400) stays for nodes and handshakes.
   */
  static final int INBOUND_LIGHT_CLIENTS_TOTAL = 128;

  public ArrayList<PeerInHandshake> peerInHandshakes = new ArrayList<>();
  @Getter private ReentrantLock peerInHandshakesLock = new ReentrantLock(false);
  public BlockingQueue<Peer> peersToReadAndParse = new LinkedBlockingQueue<>(600);
  public ArrayList<Peer> workingRead = new ArrayList<>();
  public BlockingQueue<Peer> doneRead = new LinkedBlockingQueue<>(600);

  /** The reader threads of this node, guarded by {@link #readerThreadLock}. */
  final ArrayList<ConnectionReaderThread> readerThreads = new ArrayList<>();

  final ReentrantLock readerThreadLock = new ReentrantLock(false);
  boolean startFurther;

  private final ServerContext serverContext;
  private final PeerList peerList;

  /** Ends the process if the loop dies; tests replace it. */
  ProcessRestart processRestart = new ProcessRestart();

  /** A loop that dies earlier than this waits it out before the restart; tests change it. */
  long minimumUptimeMillis = 60_000;

  /** Per-source limit on inbound connections, asked right after {@code accept()} (T211). */
  private final SourceRateLimiter inboundHandshakeLimiter;

  /** Connections the per-source limit closed since the last summary line; selector thread only. */
  private long rejectedInboundSinceLastLog;

  /** {@code System.nanoTime()} of the last summary line; selector thread only. */
  private long lastInboundRejectLogNanos;

  /** Whether a summary line was logged yet; selector thread only. */
  private boolean inboundRejectLogged;

  /**
   * Cap on half-open inbound handshakes per IPv4 address and per IPv6 /48 (T211): acquired right
   * after the per-source limit grants a connection, released in {@link #removePeerInHandshake}, the
   * one place every end of a handshake goes through. With the protocol 24 switch on it has a /64
   * level and a total too. Null until first use unless given: the switch is set after the
   * constructor.
   */
  private volatile SourceConcurrencyCap<HalfOpenConnection> halfOpenHandshakes;

  /** Handshakes the cap on half-open handshakes closed since the last summary; selector thread. */
  private long evictedHalfOpenSinceLastLog;

  /** {@code System.nanoTime()} of the last eviction summary line; selector thread only. */
  private long lastHalfOpenEvictionLogNanos;

  /** Whether an eviction summary line was logged yet; selector thread only. */
  private boolean halfOpenEvictionLogged;

  public ConnectionHandler(ServerContext serverContext, boolean startFurther) {
    this(serverContext, startFurther, newInboundHandshakeLimiter(System::nanoTime));
  }

  /** The cap on half-open inbound handshakes with the default numbers (T211). */
  static <H> SourceConcurrencyCap<H> newHalfOpenHandshakeCap() {
    return new SourceConcurrencyCap<>(INBOUND_HALF_OPEN_PER_IPV4, INBOUND_HALF_OPEN_PER_IPV6_48);
  }

  /** The cap on half-open inbound handshakes of protocol 24. */
  static <H> SourceConcurrencyCap<H> newHalfOpenHandshakeCapV24() {
    return new SourceConcurrencyCap<>(
        INBOUND_HALF_OPEN_PER_IPV4,
        INBOUND_HALF_OPEN_V24_PER_IPV6_64,
        INBOUND_HALF_OPEN_PER_IPV6_48,
        INBOUND_HALF_OPEN_V24_TOTAL);
  }

  /** The cap on established light-client links of protocol 24. */
  static <H> SourceConcurrencyCap<H> newLightClientCap() {
    return new SourceConcurrencyCap<>(
        INBOUND_LIGHT_CLIENTS_PER_IPV4,
        INBOUND_LIGHT_CLIENTS_PER_IPV6_64,
        INBOUND_LIGHT_CLIENTS_PER_IPV6_48,
        INBOUND_LIGHT_CLIENTS_TOTAL);
  }

  /** The per-source limit on inbound connections with the default numbers (T211). */
  static SourceRateLimiter newInboundHandshakeLimiter(LongSupplier nanoClock) {
    return new SourceRateLimiter(
        INBOUND_HANDSHAKE_BURST,
        INBOUND_HANDSHAKE_REFILL_PER_SECOND,
        INBOUND_HANDSHAKE_AGGREGATE_BURST,
        INBOUND_HANDSHAKE_AGGREGATE_REFILL_PER_SECOND,
        INBOUND_HANDSHAKE_MAX_TRACKED_SOURCES,
        nanoClock);
  }

  /** With the given per-source limit on inbound connections, for tests. */
  ConnectionHandler(
      ServerContext serverContext,
      boolean startFurther,
      SourceRateLimiter inboundHandshakeLimiter) {
    this(serverContext, startFurther, inboundHandshakeLimiter, null);
  }

  /** With the given limits on inbound connections, for tests. */
  ConnectionHandler(
      ServerContext serverContext,
      boolean startFurther,
      SourceRateLimiter inboundHandshakeLimiter,
      SourceConcurrencyCap<HalfOpenConnection> halfOpenHandshakes) {
    this.startFurther = startFurther;
    this.serverContext = serverContext;
    this.peerList = serverContext.getPeerList();
    this.inboundHandshakeLimiter = inboundHandshakeLimiter;
    this.halfOpenHandshakes = halfOpenHandshakes;
    try {
      this.selector = Selector.open();
    } catch (IOException e) {
      throw new UncheckedIOException("could not open a selector", e);
    }
  }

  private volatile boolean closed;

  /**
   * Closes the selector and ends the readers which wait for work. The loop calls it when it has
   * ended; the owner of a handler which was never started calls it itself.
   */
  public void close() {
    synchronized (serverKeyLock) {
      selectorLock.lock();
      try {
        closed = true;
        selector.close();
      } catch (IOException e) {
        logger.debug("could not close the selector", e);
      } finally {
        selectorLock.unlock();
      }
    }
    readerThreadLock.lock();
    try {
      readerThreads.forEach(ConnectionReaderThread::interruptIfWaiting);
    } finally {
      readerThreadLock.unlock();
    }
  }

  boolean isClosed() {
    return closed;
  }

  /** The cap on half-open inbound handshakes, for tests. */
  SourceConcurrencyCap<HalfOpenConnection> getHalfOpenHandshakeCap() {
    return halfOpenHandshakes();
  }

  /** Guards the creation of the cap; not the monitor of this thread object. */
  private final Object halfOpenCapLock = new Object();

  private SourceConcurrencyCap<HalfOpenConnection> halfOpenHandshakes() {
    SourceConcurrencyCap<HalfOpenConnection> cap = halfOpenHandshakes;
    if (cap != null) {
      return cap;
    }
    synchronized (halfOpenCapLock) {
      if (halfOpenHandshakes == null) {
        halfOpenHandshakes =
            serverContext.isProtocol24() ? newHalfOpenHandshakeCapV24() : newHalfOpenHandshakeCap();
      }
      return halfOpenHandshakes;
    }
  }

  /** The key of the listening socket {@link #bind} registered; null before. */
  private volatile SelectionKey serverKey;

  /** Guards the interest of {@link #serverKey}. */
  private final Object serverKeyLock = new Object();

  private final CompletableFuture<Void> serving = new CompletableFuture<>();

  /**
   * Completes when the listening socket of a protocol-24 node is served, which is once it has its
   * own key bundle. Never completes with the switch off, where the socket is served from the start.
   */
  public CompletableFuture<Void> whenServing() {
    return serving;
  }

  /** Leaves new connections in the backlog of the socket until {@link #serveListeningSocket}. */
  private void holdListeningSocket() {
    synchronized (serverKeyLock) {
      if (serverKey != null && !serving.isDone()) {
        serverKey.interestOps(0);
        logger.info("not accepting connections before the own key bundle exists");
      }
    }
  }

  void serveListeningSocket() {
    synchronized (serverKeyLock) {
      if (serverKey != null && serverKey.isValid()) {
        serverKey.interestOps(SelectionKey.OP_ACCEPT);
        selector.wakeup();
      }
      serving.complete(null);
    }
  }

  /** The protocol-24 links of this node; null while the switch is off or nothing needed them. */
  private volatile LinksV24 linksV24;

  /**
   * The protocol-24 links of this node, created on first use; null with the protocol 24 switch off.
   */
  LinksV24 linksV24() {
    if (!serverContext.isProtocol24()) {
      return null;
    }
    synchronized (this) {
      if (linksV24 == null) {
        linksV24 = LinksV24.of(serverContext, this);
      }
      return linksV24;
    }
  }

  /** The links if there are any; never creates them. */
  LinksV24 startedLinksV24() {
    return linksV24;
  }

  /** With links of its own settings, for tests; before anything else uses them. */
  synchronized void setLinksV24(LinksV24 links) {
    this.linksV24 = links;
  }

  /**
   * Returns the port which the ServerSocketChannel was bound to.
   *
   * @return
   */
  public int bind() {

    String forcedPort = System.getenv("PORT");

    int port = -1;
    ServerSocketChannel serverSocketChannel = null;
    try {
      serverSocketChannel = ServerSocketChannel.open();
      serverSocketChannel.configureBlocking(false);

      if (forcedPort != null) {
        port = Integer.parseInt(forcedPort) + serverContext.getNumber();
        bindToSpecificPortWithBlocking(port, serverSocketChannel);
      } else {
        port = bindToNextAvailablePort(Settings.getStartPort(), serverSocketChannel);
      }

      addServerSocketChannel(serverSocketChannel);
    } catch (IOException ex) {
      ex.printStackTrace();
      if (serverSocketChannel != null) {
        try {
          serverSocketChannel.close();
        } catch (IOException e) {
          e.printStackTrace();
        }
      }
    }

    return port;
  }

  /**
   * Opens the listening socket and sets the port of the node. A hidden node, which there is with
   * protocol 24 only, opens none; the port it would have started from still names its files.
   */
  public void listen(boolean protocol24, boolean hidden) {
    if (hidden && !protocol24) {
      logger.info("REDPANDA_HIDDEN has no effect without protocol 24");
    }
    serverContext.setHidden(protocol24 && hidden);
    if (serverContext.isHidden()) {
      String forcedPort = System.getenv("PORT");
      serverContext.setPort(
          forcedPort != null ? Integer.parseInt(forcedPort) : Settings.getStartPort());
    } else {
      serverContext.setPort(bind());
    }
  }

  int bindToNextAvailablePort(int port, ServerSocketChannel serverSocketChannel) {
    logger.info("searching port to bind to...");
    boolean bound = false;
    while (!bound) {
      try {
        serverSocketChannel.socket().bind(new InetSocketAddress(port));
        bound = true;
      } catch (Exception e) {
        logger.info(
            "could not bind to port {}: {}: {}", port, e.getClass().getName(), e.getMessage());
        port++;
      }
    }
    logger.info("bound successfully to port: %s".formatted(port));
    return port;
  }

  void bindToSpecificPortWithBlocking(int port, ServerSocketChannel serverSocketChannel) {
    logger.info("bin to specific port %s ...".formatted(port));
    boolean bound = false;
    long since = System.nanoTime();
    while (!bound) {
      try {
        serverSocketChannel.socket().bind(new InetSocketAddress(port));
        bound = true;
      } catch (Exception e) {
        // the first node waits as long as it takes, a further one counts as not started; only tests
        // set the property
        long wait = Long.getLong("redpanda.furtherPortWaitMillis", 15_000L) * 1_000_000;
        if (serverContext.getNumber() > 0
            && (Server.isShuttingDown() || System.nanoTime() - since >= wait)) {
          throw new IllegalStateException("port " + port + " stays taken", e);
        }
        logger.info(
            "could not bind to port {}, retrying: {}: {}",
            port,
            e.getClass().getName(),
            e.getMessage());
        try {
          sleep(1000L);
        } catch (InterruptedException ex) {
          currentThread().interrupt();
          ex.printStackTrace();
        }
      }
    }
    logger.info("bound successfully to port: %s".formatted(port));
  }

  void addServerSocketChannel(ServerSocketChannel serverSocketChannel) {
    try {
      selector.wakeup();
      serverKey = serverSocketChannel.register(selector, SelectionKey.OP_ACCEPT);
      selector.wakeup();
      Log.putStd("added ServerSocketChannel");

    } catch (IOException ex) {
      Logger.getLogger(ConnectionHandler.class.getName()).log(Level.SEVERE, null, ex);
    }
  }

  @Override
  public void run() {

    final String orgName = currentThread().getName();
    if (!orgName.contains(" ")) {
      currentThread().setName("IncomingHandler");
    }

    setDefaultUncaughtExceptionHandler((thread, throwable) -> Log.putCritical(throwable));

    long startedNanos = System.nanoTime();
    boolean regularEnd = false;
    try {
      ConnectionReaderThread.init(this, serverContext);

      if (serverContext.isProtocol24()) {
        holdListeningSocket();
      }
      linksV24();

      regularEnd = serveSelector();
    } catch (Throwable e) {
      report(e);
    } finally {
      try {
        if (!regularEnd) {
          restartAfterLoopEnd(startedNanos);
        }
      } finally {
        try {
          LinksV24 links = startedLinksV24();
          if (links != null) {
            links.stop();
          }
        } finally {
          close();
        }
      }
    }

    Log.putStd("ConnectionHandler thread died...");
  }

  /** Without a network the process would look healthy; no restart during a shutdown. */
  private void restartAfterLoopEnd(long startedNanos) {
    try {
      // a lasting cause must not restart the node in a tight loop
      while (!Server.isShuttingDown()
          && System.nanoTime() - startedNanos
              < TimeUnit.MILLISECONDS.toNanos(minimumUptimeMillis)) {
        sleep(100);
      }
    } catch (InterruptedException e) {
      currentThread().interrupt();
    }
    if (!Server.isShuttingDown()) {
      processRestart.restart(serverContext);
    }
  }

  /** Returns whether the loop ended because of a shutdown. */
  boolean serveSelector() {
    while (!closed && !Server.isShuttingDown()) {

      readPeersBackToSelector();

      try {
        selectorLock.lock();
        selectorLock.unlock();
        int readyChannels = selector.select(untilAcceptingAgain());

        Set<SelectionKey> selectedKeys = selector.selectedKeys();

        if (readyChannels == 0 && selectedKeys.isEmpty()) {
          continue;
        }

        Iterator<SelectionKey> keyIterator = selectedKeys.iterator();

        while (keyIterator.hasNext()) {
          handleSelectionKey(keyIterator);
        }
      } catch (Throwable e) {
        if (closed) {
          return true;
        }
        report(e);
        if (!selector.isOpen()) {
          return Server.isShuttingDown();
        }
        try {
          sleep(100);
          System.out.println("exception in selector");
        } catch (InterruptedException ex) {
          ex.printStackTrace();
          currentThread().interrupt();
        }
      }
    }
    return true;
  }

  private void readPeersBackToSelector() {
    Peer peer;

    while ((peer = doneRead.poll()) != null) {
      try {
        finishedReadingPeer(peer);
      } catch (Throwable e) {
        report(e);
        dropPeer(peer);
      }
    }
  }

  private static void dropPeer(Peer peer) {
    try {
      peer.disconnect("error on the selector thread");
    } catch (Throwable e) {
      report(e);
      closeQuietly(peer.getSocketChannel());
    }
  }

  private void handleSelectionKey(Iterator<SelectionKey> keyIterator) {
    SelectionKey key = keyIterator.next();
    keyIterator.remove();
    if (!key.isValid()) {
      logger.debug("key was invalid");
      key.cancel();
      return;
    }

    try {

      // first: another thread may cancel a link's key at any time, and only the link expects that
      if (key.attachment() instanceof LinkV24 link) {
        link.onSelected(key);
        return;
      } else if (key.isAcceptable()) {
        keyAccept(key);
        return;
      } else if (key.attachment() instanceof PeerInHandshake) {
        handlePeerInHandshake(key);
        return;
      }

      if (checkKeyAndAttachment(key)) {
        return;
      }

      if (key.isConnectable()) {
        handleKeyConnectable(key);
      } else if (key.isReadable()) {
        handleKeyReadable(key);
      } else if (key.isWritable()) {
        handleKeyWriteable(key);
      }

    } catch (Throwable e) {
      dropConnection(key, "error on the selector thread");
      report(e);
    }
  }

  /**
   * Cancels the key and closes the connection behind it. Never throws. An open listening socket
   * keeps its key, without it the node would never accept again.
   */
  private void dropConnection(SelectionKey key, String reason) {
    if (key.channel() instanceof ServerSocketChannel listening && listening.isOpen()) {
      return;
    }
    try {
      key.cancel();
      Object connection = key.attachment();
      if (connection instanceof LinkV24 link) {
        link.close(reason);
      } else if (connection instanceof PeerInHandshake peerInHandshake) {
        Log.putStd("error! " + peerInHandshake.ip);
        closeHandshake(key);
        removePeerInHandshake(peerInHandshake);
        if (isOwnedByItsPeer(peerInHandshake)) {
          peerInHandshake.getPeer().disconnect(reason);
        }
      } else if (connection instanceof Peer peer) {
        Log.putStd("error! " + peer.ip);
        peer.disconnectIfCurrent((SocketChannel) key.channel(), reason);
      }
    } catch (Throwable e) {
      report(e);
    } finally {
      closeQuietly(key.channel());
    }
  }

  private static void closeQuietly(Channel channel) {
    try {
      if (channel != null) {
        channel.close();
      }
    } catch (Throwable e) {
      report(e);
    }
  }

  private static void report(Throwable e) {
    report(e, true);
  }

  /** Never throws: it runs where a second error, say out of memory, must not end the loop. */
  private static void report(Throwable e, boolean toSentry) {
    try {
      e.printStackTrace();
      if (toSentry) {
        Log.sentry(e);
      }
    } catch (Throwable ignored) {
      // nothing left to tell it with
    }
  }

  private boolean checkKeyAndAttachment(SelectionKey key) {
    Peer peer = (Peer) key.attachment();
    if (peer == null) {
      key.cancel();
      return true;
    }

    if (!key.isValid()) {
      peer.disconnect("key is invalid.");
      return true;
    }
    return false;
  }

  /**
   * Package-private rather than private so the buffer-gone path below can be driven directly from a
   * test instead of through a real selector.
   */
  boolean handleKeyWriteable(SelectionKey key) {
    Peer peer = (Peer) key.attachment();
    peer.writeBufferLock.lock();
    try {

      int writtenBytes = 0;
      boolean remainingBytes = true;

      /**
       * First encrypt all bytes from the writebuffer to the writebuffercrypted... todo: this should
       * be done in a seperate thread/threadpool...
       */
      peer.encrypteOutputdata();

      // Re-read under the lock and null-check — the pattern every other writeBufferLock section
      // uses (Peer.encrypteOutputdata(), Peer.sendPing(), InboundCommandProcessor:949); this was
      // the only one dereferencing the field blind, on the thread where it hurts most.
      //
      // The buffers can already be gone when a key becomes writable: Peer.sendPing() sets
      // connected=false when it finds a null writeBuffer but leaves the key registered and valid,
      // and PeerJobs' reaper then frees the pair of such a peer without cancelling the key. The
      // deref below threw on the selector thread for exactly that (REDPANDAJ-2EJ / TD029). A peer
      // without buffers cannot send anything ever again, so tear it down instead of leaving a
      // zombie key that re-fires OP_WRITE on every select().
      ByteBuffer writeBufferCrypted = peer.writeBufferCrypted;
      if (writeBufferCrypted == null) {
        peer.disconnect("write buffer is gone");
        return true;
      }

      writeBufferCrypted.flip();
      remainingBytes = writeBufferCrypted.hasRemaining();
      writeBufferCrypted.compact();

      // switch buffer for reading
      if (!remainingBytes) {
        key.interestOps(SelectionKey.OP_READ);
      } else {
        try {
          writtenBytes = peer.writeBytesToPeer();
          Log.put("written bytes: " + writtenBytes, 200);
        } catch (IOException e) {
          e.printStackTrace();
          Log.putStd("could not write bytes to peer, peer disconnected?");
          peer.disconnect("could not write");
          return true;
        }
      }

      serverContext.addOutBytes(writtenBytes);
      peer.sendBytes += writtenBytes;
    } finally {
      peer.writeBufferLock.unlock();
    }
    return false;
  }

  private void handleKeyReadable(SelectionKey key) {
    Peer peer = (Peer) key.attachment();
    int interestOps = key.interestOps();

    if (interestOps == (SelectionKey.OP_WRITE | SelectionKey.OP_READ)) {
      key.interestOps(SelectionKey.OP_WRITE);
    } else if (interestOps == SelectionKey.OP_READ) {
      key.interestOps(0);
    } else {
      System.out.println("Error code 45354824173 " + interestOps);
      key.interestOps(0);
    }

    if (!workingRead.contains(peer)) {
      workingRead.add(peer);
      // offer(), not add(): the queue is bounded (600) and add() throws IllegalStateException when
      // it is full. That exception only reached handleSelectionKey's generic catch, which cancels
      // the key but never disconnects the peer — the SocketChannel stayed open and the peer stayed
      // in the peerList, i.e. we leaked a socket exactly when the node was already overloaded.
      boolean queued = false;
      try {
        queued = peersToReadAndParse.offer(peer);
      } finally {
        // else the peer would count as being read for ever
        if (!queued) {
          workingRead.remove(peer);
        }
      }
      if (!queued) {
        Log.putStd(
            "read queue full ("
                + peersToReadAndParse.size()
                + "), dropping connection to "
                + peer.ip);
        key.cancel();
        peer.disconnect("read queue full");
      }
    } else {
      Log.putStd(
          "Error code 1429172674 "
              + workingRead.size()
              + " "
              + doneRead.size()
              + " "
              + peersToReadAndParse.size());
    }
  }

  private boolean handleKeyConnectable(SelectionKey key) {
    Peer peer = (Peer) key.attachment();
    boolean connected = false;
    try {
      connected = peer.getSocketChannel().finishConnect();
    } catch (IOException | SecurityException e) {
      e.printStackTrace();
    }

    if (!connected) {
      Log.put("connection could not be established...", 150);
      key.cancel();
      peer.disconnect("connection could not be established");
      return true;
    }

    Log.putStd("Connection established...");
    key.interestOps(SelectionKey.OP_READ | SelectionKey.OP_WRITE);
    return false;
  }

  /** How long the listening socket rests after a failed {@code accept()}. */
  static final long ACCEPT_RETRY_MILLIS = 1_000;

  /** The resting listening key, null if none; selector thread only. */
  private SelectionKey pausedAcceptKey;

  private long pausedSinceNanos;

  /** Whether the last {@code accept()} failed, so that a series is reported once. */
  private boolean acceptFailing;

  /** The socket stays ready while accept() fails, so without the rest the loop would spin. */
  private void pauseAccepting(SelectionKey key, Throwable e) {
    pausedSinceNanos = System.nanoTime();
    pausedAcceptKey = key;
    key.interestOps(0);
    if (!acceptFailing) {
      acceptFailing = true;
      report(e, !(e instanceof IOException));
    }
  }

  /** The timeout for select(), 0 for none; accepts again once the rest is over. */
  private long untilAcceptingAgain() {
    SelectionKey key = pausedAcceptKey;
    if (key == null) {
      return 0;
    }
    long left =
        ACCEPT_RETRY_MILLIS - TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - pausedSinceNanos);
    if (left > 0) {
      return left;
    }
    pausedAcceptKey = null;
    if (key.isValid()) {
      key.interestOps(SelectionKey.OP_ACCEPT);
    }
    return 0;
  }

  /** A seam for tests. */
  SocketChannel accept(ServerSocketChannel listening) throws IOException {
    return listening.accept();
  }

  private void keyAccept(SelectionKey key) {
    // a connection was accepted by a ServerSocketChannel.
    ServerSocketChannel s = (ServerSocketChannel) key.channel();
    SocketChannel socketChannel;
    try {
      socketChannel = accept(s);
    } catch (IOException | RuntimeException | Error e) {
      pauseAccepting(key, e);
      return;
    }
    acceptFailing = false;

    // accept() returns null on a spurious selector wakeup / when another thread grabbed the
    // pending connection first. Dereferencing it (configureBlocking) used to NPE out of this
    // method into handleSelectionKey's generic catch.
    if (socketChannel == null) {
      return;
    }

    if (!serverContext.isNatOpen()) {
      serverContext.setNatOpen(true);
    }

    setupAcceptedChannel(socketChannel);
  }

  /**
   * Takes ownership of a freshly accepted channel: registers it with the selector and starts the
   * handshake. The accepted channel is closed on every failure path — a peer that connects and
   * resets immediately (port scanners, health checkers, hostile probes) otherwise leaked one file
   * descriptor per occurrence, since the outer handler in {@link
   * #handleSelectionKey(java.util.Iterator)} only closes channels for keys that already carry a
   * {@code PeerInHandshake}/{@code Peer} attachment, which the ServerSocketChannel key never does.
   */
  void setupAcceptedChannel(SocketChannel socketChannel) {
    PeerInHandshake peerInHandshake = null;
    boolean success = false;
    try {
      // T66: hard inbound budget. Light clients only identify themselves in the handshake, so an
      // accept-time check cannot special-case them — capping here at MAX_CONNECTIONS would turn
      // away legitimate mobile clients on a busy node (the reason redpandaj#278 added no such
      // check). Instead we stop accepting only at a generous global socket budget: the selector
      // key count covers every socket this layer owns, which is exactly the resource an accept
      // flood exhausts. With the protocol 24 switch off the node recovers below the ceiling on its
      // own — PeerJobs reaps stale handshakes after HANDSHAKE_TIMEOUT_MS and the outbound loop
      // trims connected peers toward MAX_CONNECTIONS. Soft-eviction was rejected: picking and
      // disconnecting a victim on the selector thread touches peer write locks (the T87 lock-order
      // hazard) for a state that only an attack reaches. Returning with success == false lets the
      // finally close the channel. (That concerns established peers; a half-open handshake has no
      // Peer and no write lock.)
      //
      // With the switch on an inbound link has no Peer, so the outbound loop never trims it, and
      // closing it takes no peer lock. With the budget full LinksV24 makes room for the new
      // connection, after the per-source limit and the cap on half-open handshakes: by a half-open
      // handshake or an established inbound link (its class says which one).
      //
      // T211: a full budget only refuses while no inbound handshake is half-open. Otherwise the new
      // connection, once the per-source limit grants it, takes the place of the oldest half-open
      // inbound handshake of all sources (below), so that several sources that keep their
      // handshakes half-open cannot lock everyone else out. The check comes first: a connection
      // refused here costs its source no token, and one the per-source limit refuses evicts
      // nothing.
      int registeredSockets = selector.keys().size();
      int budget =
          serverContext.isProtocol24()
              ? Settings.MAX_INBOUND_CONNECTIONS_V24
              : Settings.MAX_INBOUND_CONNECTIONS;
      boolean budgetFull = registeredSockets >= budget;
      if (budgetFull
          && halfOpenHandshakes().openHandles() == 0
          && !(serverContext.isProtocol24() && linksV24().hasEstablishedInbound())) {
        Log.put(
            "inbound connection rejected: socket budget exhausted ("
                + registeredSockets
                + " selector keys >= "
                + budget
                + ")",
            50);
        return;
      }

      // null if the peer already reset the connection — routine for scanners, so handle it as a
      // normal outcome instead of an exception; the finally below still closes the channel
      InetAddress remoteAddress = socketChannel.socket().getInetAddress();
      if (remoteAddress == null) {
        Log.put("incoming connection was already gone before setup", 12);
        return;
      }

      // T211: per-source limit, after the global budget (a connection refused there anyway costs
      // its source no token) and before anything else is done for this connection. Over the limit
      // the channel is closed by the finally below: nothing is written, no handshake state exists.
      SourceRateLimiter.Decision decision = inboundHandshakeLimiter.acquire(remoteAddress);
      if (decision != SourceRateLimiter.Decision.GRANTED) {
        noteInboundRejectedBySourceLimit(remoteAddress, decision);
        return;
      }

      // Protocol 24 only, with the switch on: no protocol-23 handshake is ever created. The link
      // takes its place in the cap on half-open handshakes itself.
      if (serverContext.isProtocol24()) {
        success = linksV24().accept(socketChannel, remoteAddress, budgetFull);
        return;
      }

      String ip = remoteAddress.getHostAddress();
      peerInHandshake = new PeerInHandshake(ip, socketChannel);

      admitHalfOpen(remoteAddress, peerInHandshake, budgetFull);

      socketChannel.configureBlocking(false);

      Log.put("incoming connection from ip: " + ip, 12);

      selector.wakeup();
      SelectionKey newKey = socketChannel.register(selector, SelectionKey.OP_READ);

      addPeerInHandshake(peerInHandshake);

      // may throw RuntimeException on a partial handshake write
      ConnectionReaderThread.sendHandshake(serverContext, peerInHandshake);

      newKey.attach(peerInHandshake);
      peerInHandshake.setKey(newKey);
      selector.wakeup();
      success = true;
    } catch (Exception ex) {
      ex.printStackTrace();
      Log.putStd("could not init connection....");
    } finally {
      if (!success) {
        if (peerInHandshake != null) {
          removePeerInHandshake(peerInHandshake);
        }
        try {
          socketChannel.close();
        } catch (IOException closeEx) {
          closeEx.printStackTrace();
        }
      }
    }
  }

  /**
   * T211: cap on half-open handshakes per IPv4 address and per IPv6 /48. A source at its cap loses
   * its oldest half-open handshake, the new one goes on. With the budget full, one half-open
   * handshake gives way in any case: the oldest of this source if it is at its cap, else the oldest
   * of all sources (none only if the reaper ended them all in the meantime, which freed their
   * sockets anyway). From here on every way out of the handshake gives the slot back, through
   * {@link #removePeerInHandshake} or {@link #releaseHalfOpen}. Protocol 24 calls it with {@code
   * budgetFull} false and makes room itself.
   *
   * @return whether another handshake was closed for it; not if the chosen one was established or
   *     closed at that moment
   */
  boolean admitHalfOpen(InetAddress remoteAddress, HalfOpenConnection handle, boolean budgetFull) {
    Optional<SourceConcurrencyCap.Eviction<HalfOpenConnection>> eviction =
        budgetFull
            ? halfOpenHandshakes().acquireInPlaceOfOldest(remoteAddress, handle)
            : halfOpenHandshakes().acquireWithReason(remoteAddress, handle);
    return eviction.map(evicted -> evictHalfOpenHandshake(evicted, remoteAddress)).orElse(false);
  }

  /**
   * Protocol 24: an older half-open handshake of the source of a new connection, or else of its
   * /48, gives way to it, if there are enough of them ({@link
   * #INBOUND_OWN_HALF_OPEN_OF_SOURCE_TO_GIVE_WAY}, {@link
   * #INBOUND_OWN_HALF_OPEN_OF_SLASH48_TO_GIVE_WAY}).
   *
   * @return whether one was closed
   */
  boolean evictOwnHalfOpenForRoom(InetAddress remoteAddress, HalfOpenConnection newcomer) {
    return evictForRoom(
        halfOpenHandshakes()
            .evictFromOwnGroup(
                remoteAddress,
                newcomer,
                INBOUND_OWN_HALF_OPEN_OF_SOURCE_TO_GIVE_WAY,
                INBOUND_OWN_HALF_OPEN_OF_SLASH48_TO_GIVE_WAY),
        SourceConcurrencyCap.EvictionReason.OWN_GROUP,
        remoteAddress);
  }

  /**
   * Protocol 24: a half-open handshake of the largest group gives way to a new connection.
   *
   * @return whether one besides {@code newcomer} was closed
   */
  boolean evictHalfOpenForRoom(InetAddress remoteAddress, HalfOpenConnection newcomer) {
    return evictForRoom(
        halfOpenHandshakes().evictFromLargestGroup(newcomer),
        SourceConcurrencyCap.EvictionReason.LARGEST_GROUP,
        remoteAddress);
  }

  private boolean evictForRoom(
      Optional<HalfOpenConnection> evicted,
      SourceConcurrencyCap.EvictionReason reason,
      InetAddress remoteAddress) {
    return evicted
        .map(
            handle ->
                evictHalfOpenHandshake(
                    new SourceConcurrencyCap.Eviction<>(handle, reason), remoteAddress))
        .orElse(false);
  }

  /** The inbound handshakes that are half-open now. */
  int halfOpenCount() {
    return halfOpenHandshakes().openHandles();
  }

  /** Gives the slot of a protocol-24 link back; a link that holds none is ignored. */
  void releaseHalfOpen(HalfOpenConnection handle) {
    halfOpenHandshakes().release(handle);
  }

  /** Protocol 24: the source of a failed inbound handshake pays for it once more. */
  void chargeInbound(InetAddress source) {
    inboundHandshakeLimiter.charge(source);
  }

  /**
   * Counts a connection closed by the per-source limit and logs a summary at most once per {@link
   * #INBOUND_HANDSHAKE_REJECT_LOG_INTERVAL_MS}: the first rejection right away, later ones with the
   * next rejection after the interval has passed.
   */
  private void noteInboundRejectedBySourceLimit(
      InetAddress source, SourceRateLimiter.Decision decision) {
    rejectedInboundSinceLastLog++;
    long now = System.nanoTime();
    if (inboundRejectLogged
        && now - lastInboundRejectLogNanos
            < INBOUND_HANDSHAKE_REJECT_LOG_INTERVAL_MS * 1_000_000L) {
      return;
    }
    logger.warn(
        "per-source inbound connection limit: closed {} connection(s) since the last report"
            + " (latest refused by {})",
        rejectedInboundSinceLastLog,
        describeRefusal(source, decision));
    rejectedInboundSinceLastLog = 0;
    lastInboundRejectLogNanos = now;
    inboundRejectLogged = true;
  }

  /**
   * Ends a half-open handshake that gave way to a new one, at a cap on half-open handshakes or
   * while the inbound socket budget is full. Cancels its key, closes its socket without an answer
   * (like a quiet drop) and removes it, then counts it for the summary line.
   *
   * @return false if a protocol-24 link was established or closed at this moment, so that nothing
   *     was closed here
   */
  private boolean evictHalfOpenHandshake(
      SourceConcurrencyCap.Eviction<HalfOpenConnection> eviction, InetAddress source) {
    if (eviction.handle() instanceof LinkV24 link) {
      if (!link.expire()) {
        return false;
      }
    } else {
      PeerInHandshake evicted = (PeerInHandshake) eviction.handle();
      SelectionKey evictedKey = evicted.getKey();
      if (evictedKey != null) {
        evictedKey.cancel();
      }
      try {
        evicted.getSocketChannel().close();
      } catch (IOException e) {
        logger.debug("could not close an evicted half-open handshake", e);
      }
      removePeerInHandshake(evicted);
    }
    noteHalfOpenHandshakeEvicted(
        switch (eviction.reason()) {
          case KEY_CAP -> describeHalfOpenCap(source);
          case SOURCE_CAP ->
              "the /64 "
                  + SourceRateLimiter.sourceOf(source)
                  + ", cap "
                  + INBOUND_HALF_OPEN_V24_PER_IPV6_64
                  + " half-open handshakes per /64";
          case OLDEST_OVERALL -> describeInboundBudget();
          case OWN_GROUP ->
              "a full socket budget: one of the same address or /48, which had several";
          case LARGEST_GROUP ->
              "a full total of half-open handshakes or socket budget: the oldest of the largest"
                  + " group";
        });
    return true;
  }

  /**
   * Counts a handshake closed by the cap on half-open handshakes and logs a summary at most once
   * per {@link #INBOUND_HANDSHAKE_REJECT_LOG_INTERVAL_MS}: the first one right away, later ones
   * with the next eviction after the interval has passed.
   */
  private void noteHalfOpenHandshakeEvicted(String reason) {
    evictedHalfOpenSinceLastLog++;
    long now = System.nanoTime();
    if (halfOpenEvictionLogged
        && now - lastHalfOpenEvictionLogNanos
            < INBOUND_HANDSHAKE_REJECT_LOG_INTERVAL_MS * 1_000_000L) {
      return;
    }
    logger.warn(
        "half-open handshake cap: closed {} oldest half-open handshake(s) since the last report"
            + " (latest for {})",
        evictedHalfOpenSinceLastLog,
        reason);
    evictedHalfOpenSinceLastLog = 0;
    lastHalfOpenEvictionLogNanos = now;
    halfOpenEvictionLogged = true;
  }

  /** Why the oldest half-open handshake of all sources was closed. */
  static String describeInboundBudget() {
    return "the inbound socket budget of "
        + Settings.MAX_INBOUND_CONNECTIONS
        + " sockets, full: the oldest half-open handshake of all sources";
  }

  /** The key of {@code source} in the cap on half-open handshakes, with that key's cap. */
  String describeHalfOpenCap(InetAddress source) {
    int cap = halfOpenHandshakes().capOf(source);
    if (SourceRateLimiter.sourceOf(source).ipv6()) {
      return "the /48 "
          + SourceRateLimiter.aggregateOf(source)
          + ", cap "
          + cap
          + " half-open handshakes per /48";
    }
    return "the source "
        + SourceRateLimiter.sourceOf(source)
        + ", cap "
        + cap
        + " half-open handshakes per IPv4 address";
  }

  /** Which level of the per-source limit refused {@code source}, with that level's limits. */
  static String describeRefusal(InetAddress source, SourceRateLimiter.Decision decision) {
    if (decision == SourceRateLimiter.Decision.REFUSED_AGGREGATE) {
      return "the /48 aggregate "
          + SourceRateLimiter.aggregateOf(source)
          + ", limit "
          + INBOUND_HANDSHAKE_AGGREGATE_BURST
          + " at once and "
          + INBOUND_HANDSHAKE_AGGREGATE_REFILL_PER_SECOND
          + "/s per /48";
    }
    return "the source "
        + SourceRateLimiter.sourceOf(source)
        + ", limit "
        + INBOUND_HANDSHAKE_BURST
        + " at once and "
        + INBOUND_HANDSHAKE_REFILL_PER_SECOND
        + "/s per source";
  }

  public void addPeerInHandshake(PeerInHandshake peerInHandshake) {
    peerInHandshakesLock.lock();
    try {
      peerInHandshakes.add(peerInHandshake);
    } finally {
      peerInHandshakesLock.unlock();
    }
  }

  /**
   * Puts a peer whose reader thread is done back under the selector's OP_READ interest.
   *
   * <p>The key is read once into a local: {@code getSelectionKey()} is volatile and a concurrent
   * {@link Peer#setupConnectionForPeer(PeerInHandshake)} replaces it, so reading it twice could mix
   * the interest ops of one key into another.
   *
   * <p>A cancelled key used to be logged (with the misspelling "key was canneled", kept here so old
   * incident logs stay greppable) and otherwise ignored, which left the peer {@code connected ==
   * true} with a key nobody reads any more: no OP_READ interest is ever restored, so the socket
   * delivers nothing, every send goes into a write buffer that is never flushed, and the outbound
   * thread's duplicate guards keep counting the peer as a live connection — a node that is silently
   * gone but occupies its slot forever (TD165). The peer is torn down instead so the normal
   * reconnect path can run. Only when the cancelled key is still the peer's current one: after a
   * swap the cancelled key belongs to the previous connection and the fresh one must not be
   * disconnected.
   *
   * <p>{@link Peer#setupConnectionForPeer(PeerInHandshake)} aside, one part of that hole was
   * already covered: {@code setWriteBufferFilled()} above disconnects a connected peer whose key is
   * invalid <em>at that moment</em>. What was left is the key being cancelled between the two calls
   * (the selector thread runs this while reader threads and {@code disconnect()} cancel keys), and
   * a connected peer whose write buffer is gone, for which {@code setWriteBufferFilled()} returns
   * early without looking at the key at all.
   */
  void finishedReadingPeer(Peer p) {
    workingRead.remove(p);

    // ToDo: optimize
    p.writeBufferLock.lock();
    try {
      p.setWriteBufferFilled();
    } finally {
      p.writeBufferLock.unlock();
    }

    SelectionKey key = p.getSelectionKey();
    if (key == null) {
      if (p.isConnected()) {
        p.disconnect("no selection key after reading");
      }
      return;
    }

    try {
      key.interestOps(key.interestOps() | SelectionKey.OP_READ);
    } catch (CancelledKeyException e) {
      logger.info(
          "selection key of {}:{} was cancelled while the peer was queued for reading",
          p.getIp(),
          p.getPort());
      if (p.getSelectionKey() == key && p.isConnected()) {
        p.disconnect("selection key cancelled, the connection is no longer readable");
      }
    }
  }

  private void handlePeerInHandshake(SelectionKey key) {
    try {

      PeerInHandshake peerInHandshake = (PeerInHandshake) key.attachment();

      if (key.isConnectable()) {
        boolean connected = false;
        try {
          connected = peerInHandshake.getSocketChannel().finishConnect();
        } catch (IOException | SecurityException ignored) {
          // connection could not be established, will be handled by !connected check
        }

        if (!connected) {
          Log.put("connection could not be established...", 150);
          closeHandshake(key);
          return;
        }

        // we have to remove the OP_CONNECT interest or the selection key will be faulty
        key.interestOps(SelectionKey.OP_READ);

        Log.putStd("Connection established...");
        ConnectionReaderThread.sendHandshake(serverContext, peerInHandshake);
      }
      if (key.isReadable()) {

        /** Lets read that data from the other Peer. */
        ByteBuffer allocate = ByteBuffer.allocate(117);
        int read = peerInHandshake.getSocketChannel().read(allocate);
        if (read == -1) {
          System.out.println("peer disconnected...");
          closeHandshake(key);
          return;
        } else if (read == 0) {
          System.out.println("read zero bytes...");
          return;
        }

        allocate.flip();

        if (!peerInHandshake.isEncryptionActive()) {

          Log.put("read: " + read + " " + key.interestOps(), 150);

          /**
           * The buffer the plaintext handshake commands are decoded from. Usually the read buffer
           * itself; a previous read that ended mid-command hands its tail over here
           * (REDPANDAJ-2FA), and then it is the concatenation of both.
           */
          ByteBuffer plaintext = allocate;

          boolean handshakeParsed = true;
          if (peerInHandshake.getStatus() == 0) {
            /** The status indicates that no handshake was parsed before for this PeerInHandshake */
            handshakeParsed =
                ConnectionReaderThread.parseHandshake(serverContext, peerInHandshake, allocate);
            if (handshakeParsed) {
              // parseHandshake() consumed the 30-byte handshake and compacted the buffer, so
              // whatever the peer coalesced behind it is now at the front, ready to be flipped
              // for reading. Dropping it here is the same defect as REDPANDAJ-2FA.
              allocate.flip();
            }
          }

          /**
           * For a status other than 0 the first handshake was already parsed before for this
           * PeerInHandshake. Here we are providing more data for the other Peer like the public
           * key.
           */
          if (handshakeParsed) {
            plaintext = peerInHandshake.prependPlaintextHandshakeCarry(allocate);
            if (!parsePlaintextHandshakeCommands(peerInHandshake, plaintext)) {
              return;
            }
          }

          /** Lets check if we are ready to start the encryption for this handshaking peer */
          if (peerInHandshake.getStatus() == -1 && !peerInHandshake.isWeSendOurRandom()) {
            byte[] keyMaterialFromUs = peerInHandshake.getEphemeralPublicFromUs();
            ByteBuffer activateEncryptionBuffer = ByteBuffer.allocate(1 + keyMaterialFromUs.length);
            activateEncryptionBuffer.put(Command.ACTIVATE_ENCRYPTION);

            activateEncryptionBuffer.put(keyMaterialFromUs);

            activateEncryptionBuffer.flip();

            long write = peerInHandshake.getSocketChannel().write(activateEncryptionBuffer);
            Log.put("written bytes for ACTIVATE_ENCRYPTION: " + write, 100);
            peerInHandshake.setWeSendOurRandom(true);
          }

          if (peerInHandshake.getStatus() == -1
              && peerInHandshake.isAwaitingEncryption()
              && peerInHandshake.hasPublicKey()) {
            peerInHandshake.setAwaitingEncryption(false);

            Log.put("lets generate the shared secret", 80);

            peerInHandshake.calculateSharedSecret(serverContext);

            /**
             * Shared Secret and IV calculated via ECDH and random bytes, lets activate the
             * encryption
             */
            peerInHandshake.activateEncryption();

            /** lets send the first ping */
            ByteBuffer bytesSendToPing = ByteBuffer.allocate(1);
            bytesSendToPing.put(Command.PING);
            bytesSendToPing.flip();

            // a v23 GCM frame for a single byte needs 33 bytes, so borrow a bit more
            ByteBuffer byteBuffer = ByteBufferPool.borrowObject(64);
            if (byteBuffer == null) {
              // TD186: a failed borrow (the pool stayed exhausted, the factory failed or an
              // invalid buffer could not be replaced) used to NPE
              // inside encrypt() and surface as the generic "Handshake failed with throwable"
              // Sentry error. Without the PING the peer never completes the handshake anyway, so
              // drop the half-open connection cleanly.
              logger.warn(
                  "no buffer available to send the handshake PING, dropping the connection");
              key.cancel();
              peerInHandshake.getSocketChannel().close();
              return;
            }

            peerInHandshake.getPeerChiperStreams().encrypt(bytesSendToPing, byteBuffer);

            byteBuffer.flip();

            try {
              int write = peerInHandshake.getSocketChannel().write(byteBuffer);
              Log.put("written bytes for PING: " + write, 80);
            } catch (IOException e) {
              e.printStackTrace();
            }

            byteBuffer.compact();
            ByteBufferPool.returnObject(byteBuffer);

            /**
             * REDPANDAJ-2DS: if the peer's ACTIVATE_ENCRYPTION and its first GCM frame (counter 0)
             * were coalesced by the kernel into this single read(), 'plaintext' still holds the
             * ciphertext of that first frame after the plaintext branch above stopped at the
             * ACTIVATE_ENCRYPTION command. Encryption is active now (activateEncryption() just
             * ran), so feed the leftover bytes into decrypt() right away instead of silently
             * dropping them - dropping them would desync the receive counter and the next frame
             * would fail with "unexpected GCM frame nonce".
             */
            if (plaintext.hasRemaining()) {
              handleFirstEncryptedCommand(peerInHandshake, plaintext);
            }
          }

        } else {
          /** The encryption is active in this section, lets check that first ping */
          handleFirstEncryptedCommand(peerInHandshake, allocate);
        }
      }

    } catch (IOException e) {
      Log.put("caught io exception in handshake...", 20);
      closeHandshake(key);
    } catch (PeerProtocolException e) {
      // A peer that completed the v23 handshake but then sent a malformed first GCM frame (bogus
      // length/nonce/tag, REDPANDAJ-2DX) is expected hostile-network noise (port scanners,
      // non-conformant or stale clients), not an application bug. Drop the half-open connection
      // quietly instead of reporting a Sentry error on every occurrence.
      Log.put("malformed first encrypted frame, dropping handshake: " + e.getMessage(), 20);
      closeHandshake(key);
    } catch (Exception e) {
      Log.put("Handshake failed with throwable...", 5);
      Log.sentry(e);
      closeHandshake(key);
    } finally {
      removeHandshakeIfClosed(key);
    }
  }

  /**
   * Ends a handshake on the selector thread: cancels its key and, while the socket still belongs to
   * the handshake, closes it. Once a {@link Peer} has taken the socket over, only the key is
   * cancelled, as before: normally the key then carries that peer, but if {@link #setupConnection}
   * fails between {@link Peer#setupConnectionForPeer} and re-attaching the key, the key still
   * carries the handshake while the peer already owns the socket.
   */
  static void closeHandshake(SelectionKey key) {
    key.cancel();
    if (key.attachment() instanceof PeerInHandshake peerInHandshake
        && !isOwnedByItsPeer(peerInHandshake)) {
      try {
        peerInHandshake.getSocketChannel().close();
      } catch (IOException ignored) {
        // already tearing down this handshake
      }
    }
  }

  /** Whether the handshake's {@link Peer} has taken its socket over. */
  private static boolean isOwnedByItsPeer(PeerInHandshake peerInHandshake) {
    Peer peer = peerInHandshake.getPeer();
    return peer != null && peer.getSocketChannel() == peerInHandshake.getSocketChannel();
  }

  /**
   * Every end of a handshake on this path closes its socket: a public key that does not match the
   * announced KademliaId or does not decode, a degenerate ephemeral key, a wrong or malformed first
   * encrypted command, an unsupported protocol version, a connection to ourselves, and also (via
   * {@link #closeHandshake}) end of stream, an {@link IOException}, any other exception and an
   * outbound connect that failed. Such a handshake is over, so it leaves {@link #peerInHandshakes}
   * and gives its slot in the cap on half-open handshakes back in the same event, through {@link
   * #removePeerInHandshake}, instead of waiting for the reaper in {@code PeerJobs}. A handshake
   * that goes on keeps its open socket and stays. A completed handshake is no longer the key's
   * attachment (it was handed to its {@link Peer} and removed in {@link #setupConnection}).
   */
  private void removeHandshakeIfClosed(SelectionKey key) {
    if (key.attachment() instanceof PeerInHandshake peerInHandshake
        && !peerInHandshake.getSocketChannel().isOpen()) {
      removePeerInHandshake(peerInHandshake);
    }
  }

  /**
   * Consumes the plaintext handshake commands (REQUEST_PUBLIC_KEY / SEND_PUBLIC_KEY /
   * ACTIVATE_ENCRYPTION) that are available in {@code buffer}.
   *
   * <p>REDPANDAJ-2FA: this used to parse exactly ONE command per {@code read()} and silently
   * discard the rest of the buffer. TCP is a byte stream, so a peer that answers our
   * REQUEST_PUBLIC_KEY in the same event-loop turn in which it sends its own REQUEST_PUBLIC_KEY
   * puts both commands into a single segment. We then answered the first one and dropped its
   * 65-byte SEND_PUBLIC_KEY, so the handshake stayed in status 1 forever: neither of the {@code
   * status == -1} blocks in the caller runs, we never send our own ACTIVATE_ENCRYPTION and never
   * activate encryption — while the peer treats the connection as usable and writes requests into
   * it until its own watchdog redials. In the emulator duo E2E this cost ~60 s of dead connection
   * plus the client's 90 s ack timeout and re-send backoff, i.e. a ~130 s first delivery.
   *
   * <p>Stops at the first command it cannot fully parse instead of resyncing mid-stream, and stops
   * right after ACTIVATE_ENCRYPTION so the caller's REDPANDAJ-2DS block still sees a coalesced
   * first GCM frame as leftover ciphertext.
   *
   * @return {@code false} if the connection was torn down and the caller must stop processing this
   *     read event, {@code true} otherwise.
   */
  private boolean parsePlaintextHandshakeCommands(
      PeerInHandshake peerInHandshake, ByteBuffer buffer) throws IOException {

    // The plaintext phase knows exactly three commands, so a well-behaved peer never sends more
    // than that in one read. The cap keeps a hostile peer from turning a single 117-byte read of
    // REQUEST_PUBLIC_KEY bytes into 117 public-key writes (65 bytes each) back at it.
    int commandsLeft = MAX_PLAINTEXT_HANDSHAKE_COMMANDS_PER_READ;

    while (buffer.hasRemaining() && commandsLeft-- > 0) {
      byte command = buffer.get();

      if (command == Command.REQUEST_PUBLIC_KEY) {
        /** The other Peer requested our public key, lets send our public key! */
        ConnectionReaderThread.sendPublicKeyToPeer(serverContext, peerInHandshake);
      } else if (command == Command.SEND_PUBLIC_KEY && peerInHandshake.getStatus() == 1) {
        /**
         * We got the public key of the Peer, lets store it and check that this public key indeed
         * corresponds to the KademliaId (v23: 64-byte Ed25519/X25519 export).
         */
        if (buffer.remaining() < NodeId.PUBLIC_KEYLEN) {
          return carryOverIncompleteCommand(peerInHandshake, buffer);
        }
        byte[] bytesPublicKey = new byte[NodeId.PUBLIC_KEYLEN];
        buffer.get(bytesPublicKey);

        NodeId nodeId;
        try {
          nodeId = NodeId.importPublic(bytesPublicKey);
        } catch (IllegalArgumentException e) {
          /**
           * REDPANDAJ-2EH: these 64 bytes are unauthenticated remote input, and the signature port
           * rejects a malformed Ed25519 encoding (non-canonical or small-order point), which
           * NodeId.importPublic reports as an IllegalArgumentException. That is hostile-network
           * noise, not an application bug — reject it exactly like the KademliaId mismatch right
           * below instead of letting the exception escape into the generic handler (error-level
           * Sentry event, socket left half-open until the handshake reaper).
           */
          Log.put("Malformed public key from peer, closing connection...", 20);
          peerInHandshake.setStatus(2);
          peerInHandshake.getSocketChannel().close();
          return false;
        }

        Log.put("new nodeid from peer: " + nodeId.getKademliaId(), 20);

        if (!peerInHandshake.getIdentity().equals(nodeId.getKademliaId())) {
          /**
           * We obtained a public key which does not match the KademliaId of this Peer and should
           * cancel that connection here.
           */
          Log.put("Wrong KademliaId/Public Key for that peer...", 20);
          peerInHandshake.setStatus(2);
          peerInHandshake.getSocketChannel().close();
          return false;
        }
        /**
         * We obtained the correct public key and can add it to the Peer and lets set that
         * peerInHandshake status to waiting for encryption
         */
        peerInHandshake.getPeer().setNodeId(nodeId);
        peerInHandshake.setNodeId(nodeId);
        peerInHandshake.setStatus(-1);
      } else if (command == Command.ACTIVATE_ENCRYPTION) {

        /**
         * We received the byte to activate the encryption; the payload is the ephemeral public key
         * of the peer, as long as the link suite's key agreement says (v23: 32-byte X25519).
         */
        int ephemeralKeyLength = peerInHandshake.ephemeralPublicKeyLength();
        if (buffer.remaining() < ephemeralKeyLength) {
          return carryOverIncompleteCommand(peerInHandshake, buffer);
        }
        byte[] ephemeralFromThem = new byte[ephemeralKeyLength];
        buffer.get(ephemeralFromThem);
        peerInHandshake.setEphemeralPublicFromThem(ephemeralFromThem);

        peerInHandshake.setAwaitingEncryption(true);

        System.out.println("parsed ACTIVATE_ENCRYPTION");
        // Anything left belongs to the encrypted stream (REDPANDAJ-2DS), not to this loop.
        return true;
      } else {
        // Not a plaintext handshake command we can act on in this state. Do not try to resync on
        // the following bytes — that is how a desynced stream turns into random command dispatch.
        break;
      }
    }
    return true;
  }

  /**
   * Stashes a plaintext handshake command whose payload has not fully arrived yet, so the next read
   * can decode it (REDPANDAJ-2FA). {@code buffer} is positioned right after the command byte, which
   * is rewound back into the stash.
   *
   * <p>Before this, an incomplete SEND_PUBLIC_KEY threw {@code BufferUnderflowException} into the
   * generic catch and an incomplete ACTIVATE_ENCRYPTION closed the connection ("not enough bytes
   * for encryption..."). Both cost the peer a full redial, and the light client that hit the latter
   * during an S4 reconnect did not come back at all.
   *
   * @return always {@code true} for the "wait for more bytes" case; {@code false} only when the
   *     stash would exceed the longest plaintext command, which no conforming peer can produce.
   */
  private boolean carryOverIncompleteCommand(PeerInHandshake peerInHandshake, ByteBuffer buffer)
      throws IOException {
    buffer.position(buffer.position() - 1); // put the command byte back
    byte[] carry = new byte[buffer.remaining()];
    buffer.get(carry);
    if (carry.length > MAX_PLAINTEXT_HANDSHAKE_COMMAND_LEN) {
      // Cannot happen for a conforming peer: we only get here when the command is INcomplete, so
      // the tail is shorter than the command. Belt and braces against an unbounded stash.
      System.out.println("oversized plaintext handshake remainder... " + carry.length);
      peerInHandshake.getSocketChannel().close();
      return false;
    }
    peerInHandshake.setPlaintextHandshakeCarry(carry);
    Log.put(
        "plaintext handshake command split across reads, carrying " + carry.length + " byte(s)",
        20);
    return true;
  }

  /**
   * Decrypts one ciphertext buffer expected to contain the peer's first GCM frame (counter 0) and
   * finishes the handshake if it is a PING. Used both for the normal case (a dedicated read event
   * with encryption already active) and for leftover bytes that arrived coalesced with
   * ACTIVATE_ENCRYPTION in the same read() (REDPANDAJ-2DS).
   */
  private void handleFirstEncryptedCommand(PeerInHandshake peerInHandshake, ByteBuffer cipherText)
      throws IOException, PeerProtocolException {
    System.out.println("received first encrypted command...");

    ByteBuffer tempHandshakeReadBuffer = ByteBufferPool.borrowObject(64);
    if (tempHandshakeReadBuffer == null) {
      // TD186: both decrypt() below and the clear() in the finally block dereferenced this
      // unconditionally. The frame cannot be decrypted without a plaintext buffer and dropping it
      // would desync the GCM receive counter, so the handshake ends here.
      logger.warn(
          "no buffer available to decrypt the first encrypted command, dropping the handshake");
      peerInHandshake.getSocketChannel().close();
      return;
    }

    try {
      peerInHandshake.getPeerChiperStreams().decrypt(cipherText, tempHandshakeReadBuffer);

      tempHandshakeReadBuffer.flip();

      if (!tempHandshakeReadBuffer.hasRemaining()) {
        // the frame's ciphertext was not fully available yet (e.g. split across reads);
        // GcmFramedStreams buffers it internally and will decode it once the rest arrives.
        return;
      }

      byte decryptedCommand = tempHandshakeReadBuffer.get();

      if (decryptedCommand == Command.PING) {
        System.out.println("received first ping...");

        /**
         * We can now safely transfer the open connection from the peerInHandshake to the actual
         * peer
         */
        if (setupConnection(peerInHandshake.getPeer(), peerInHandshake)) {
          // Re-read the peer: setupConnection may have re-targeted the handshake at the registered
          // peer object when the one we came in with turned out to be an unregistered duplicate
          // (TD142). The leftover plaintext belongs to the peer that actually owns the socket now.
          //
          // Only when the connection was actually kept: on the abort paths the handshake socket is
          // closed and the peer we would copy into may be a different, still connected peer whose
          // plaintext stream these bytes would corrupt (Copilot review, PR #339).
          copyRemainingReadBytesToPeerBuffer(tempHandshakeReadBuffer, peerInHandshake.getPeer());
        }
      } else {
        System.out.println("got wrong first command, lets disconnect");
        peerInHandshake.getSocketChannel().close();
      }
    } finally {
      // ByteBufferPool.returnObject requires position == 0 && limit == capacity, or it
      // invalidates the buffer (destroying it + logging a Sentry warning) instead of pooling it.
      // The early return above (no complete frame yet - an expected, regular occurrence, not an
      // error) left the buffer flipped but not compacted, which would otherwise trip that check
      // on every such read; clear() normalizes every exit path (including exceptions) in one place
      // instead of relying on a compact() call before each return.
      tempHandshakeReadBuffer.clear();
      ByteBufferPool.returnObject(tempHandshakeReadBuffer);
    }
  }

  private void copyRemainingReadBytesToPeerBuffer(ByteBuffer tempHandshakeReadBuffer, Peer peer) {
    if (!tempHandshakeReadBuffer.hasRemaining()) {
      return;
    }
    // peer.readBuffer is only ever touched under writeBufferLock (claim/restore in
    // ConnectionReaderThread.readConnection, Peer.disconnect(), Peer.decryptInputData() —
    // REDPANDAJ-2EF). Take the same lock so this post-handshake write neither races a reader
    // restoring leftover bytes nor writes into a buffer a reader has just claimed.
    // Known pre-existing limitation (unchanged by T50): if the new connection's first socket
    // bytes get decrypted by a reader before this copy runs, the handshake leftovers end up
    // AFTER them in the plaintext stream — a misparse then disconnects and resyncs the
    // connection. The lock prevents structural buffer corruption, not this ordering.
    peer.getWriteBufferLock().lock();
    try {
      if (peer.readBuffer == null) {
        peer.readBuffer = ByteBufferPool.borrowObject(tempHandshakeReadBuffer.remaining());
        if (peer.readBuffer == null) {
          // TD186: the put() below dereferenced this unconditionally. These are already-decrypted
          // plaintext bytes of the new connection; keeping the connection without them would
          // misparse the stream (see the ordering note above), so tear it down instead of NPEing
          // on the selector thread. disconnect() takes the same reentrant writeBufferLock.
          logger.warn(
              "no buffer available for the handshake leftovers, disconnecting {}", peer.getIp());
          peer.disconnect("no plaintext buffer available for the handshake leftovers");
          return;
        }
      }
      peer.readBuffer.put(tempHandshakeReadBuffer);
    } finally {
      peer.getWriteBufferLock().unlock();
    }
  }

  /**
   * Completes a handshake and hands the finished connection to the {@link Peer} object that owns
   * this identity. <b>Runs on the NIO selector thread.</b>
   *
   * <p><b>Duplicate-connection policy (TD142).</b> Exactly one policy decides which socket survives
   * when more than one connection to the same node exists: <em>the newest one wins</em>, which is
   * what {@link Peer#setupConnectionForPeer(PeerInHandshake)} has implemented since T54 (it
   * disconnects whatever the peer held and adopts the fresh channel). This method used to
   * contradict that on one path: when {@code peerList.add()} answered with a <em>different</em>,
   * already-registered peer object, it disconnected the connection that had just completed — i.e.
   * it kept the oldest.
   *
   * <p>Two ends of one socket then made opposite decisions, and that is the node1&lt;-&gt;node2
   * reconnect loop observed on the testnet on 2026-09-03 (~25 redials/min, symmetric, no direct DHT
   * path, and {@code ss} showing no TCP connection between the two nodes at all): the accepting
   * side adopted the new socket and thereby tore down its own working connection, while the
   * dialling side — which had dialled through an unregistered second {@code Peer} object for the
   * same node — closed that very socket as a "duplicate parallel connection" a few milliseconds
   * later. Both ends were left with nothing and redialled, forever.
   *
   * <p>So the completed connection is now always handed to the registered peer instead of being
   * thrown away, and the unregistered duplicate object is dropped from the peer list (via {@link
   * PeerList#removeExact(Peer)}, not {@code remove()}, which would evict the registered peer
   * instead) so the outbound thread stops dialling through it. That also keeps TD020's actual
   * requirement — no unregistered, still-reading orphan peer survives — and satisfies it more
   * directly than before: the duplicate never adopts the socket in the first place.
   *
   * <p>Lock order: the peer list write lock is taken first and released again, then the target
   * peer's {@code writeBufferLock} — the two are no longer nested at all, so the inversion hazard
   * documented on {@link PeerList} ("Lock order") cannot arise here.
   *
   * @return {@code true} if the connection was kept and is now owned by a peer; {@code false} if it
   *     was dropped (peer list lock unavailable, or the peer refused to adopt it). Callers must not
   *     touch the peer's buffers on {@code false} — the socket is gone and the peer the handshake
   *     points at may be a different, still connected one.
   */
  public boolean setupConnection(Peer peerOrigin, PeerInHandshake peerInHandshake) {

    removePeerInHandshake(peerInHandshake);

    /**
     * If this is a new connection not initialized by us this peer might not be in our PeerList,
     * lets add it by KademliaId. Resolving the owner happens BEFORE any connection state is moved,
     * so a peer object that turns out to be an unregistered duplicate never adopts the socket.
     */
    Peer registered;
    try {
      registered = peerList.add(peerOrigin, PEERLIST_LOCK_TIMEOUT_MS);
    } catch (PeerList.PeerListBusyException e) {
      // T87 safety net. The selector thread is the single thread that accepts new sockets and
      // services the reads and writes of every existing connection, so parking it here does not
      // cost one connection, it takes the node off the network — which is exactly what happened
      // on 2026-07-29, where the wedged selector left the listen backlog full and the process
      // alive but unreachable. Whatever holds the peer list lock for this long is a bug of its
      // own, so make it loud rather than silent, and keep the event loop running.
      logger.error(
          "peer list lock unavailable on the selector thread, dropping the connection to {}:{}"
              + " (KadId: {})",
          peerOrigin.getIp(),
          peerOrigin.getPort(),
          peerInHandshake.getIdentity(),
          e);
      Log.sentry(e);
      dropHandshakeConnection(peerInHandshake);
      // Only tear the peer down when it has nothing to lose. Since the peer list lock is now taken
      // BEFORE any connection state is moved, peerOrigin can be the already-registered peer with a
      // live, unrelated connection — disconnecting it would turn transient lock contention into a
      // forced disconnect of a healthy socket (Copilot review, PR #339). The disconnect is still
      // wanted for a peer we were dialling, where it clears isConnecting/authed.
      if (!peerOrigin.isConnected()) {
        peerOrigin.disconnect("peer list lock unavailable on the selector thread");
      }
      return false;
    }

    Peer target = peerOrigin;
    if (registered != null && registered != peerOrigin) {
      // peerOrigin is a second Peer object for a node we already track: either a racing parallel
      // handshake that built its own object (TD020), or a duplicate that lives in the peer list
      // because an id-less seed/restored entry and a handshake-built entry share one address. It
      // was never registered, so nothing can reach it — but the far side has already committed to
      // this socket, so hand the socket to the registered peer rather than dropping it (TD142).
      logger.info(
          "connection completed on an unregistered duplicate peer object (KadId: {}); handing the"
              + " connection to the registered peer and dropping the duplicate",
          peerInHandshake.getIdentity());
      peerList.removeExact(peerOrigin);
      // If this duplicate object was itself connected on an OLDER socket of its own, that socket
      // is now unreachable: nothing in the peer list points at the object any more, but the
      // selector still reads it. Tear it down — this is TD020's orphan requirement, applied to the
      // connection the duplicate already had rather than to the one that just completed (which
      // belongs to peerInHandshake and is handed to the registered peer below).
      if (peerOrigin.isConnected()) {
        peerOrigin.disconnect("unregistered duplicate peer object replaced by the registered peer");
      }
      peerInHandshake.setPeer(registered);
      target = registered;
    }

    if (losesTheSimultaneousOpenTieBreak(target, peerInHandshake)) {
      logger.info(
          "simultaneous open with {}: keeping the connection dialled by the lower KademliaId and"
              + " dropping this one",
          peerInHandshake.getIdentity());
      dropHandshakeConnection(peerInHandshake);
      return false;
    }

    ReentrantLock writeBufferLock = target.getWriteBufferLock();
    writeBufferLock.lock();

    try {

      peerInHandshake.setSelectorLock(selectorLock);
      target.setupConnectionForPeer(peerInHandshake);

      if (!target.isConnected()) {
        // setupConnectionForPeer bailed out before adopting the channel (it disconnects and
        // returns early when the write buffers cannot be allocated, REDPANDAJ-TD010). Attaching
        // the key to a disconnected peer and reporting success would leave a selector key on a
        // dead peer and leak the handshake socket, which nobody owns at this point (Copilot
        // review, PR #339).
        logger.error(
            "peer did not adopt the completed connection (KadId: {}), dropping it",
            peerInHandshake.getIdentity());
        dropHandshakeConnection(peerInHandshake);
        return false;
      }

      // update the selection key to the actual peer
      peerInHandshake.getKey().attach(target);

      // A clear success message for e2e and operators, logged for the connection we actually keep.
      logger.info(
          "Connected successfully to {}:{} (KadId: {})",
          target.getIp(),
          target.getPort(),
          peerInHandshake.getIdentity());

      /** Lets search for the Node object for that peer and load it. */
      if (!peerInHandshake.isLightClient()) {
        Node byKademliaId = Node.getByKademliaId(serverContext, peerInHandshake.getIdentity());
        if (byKademliaId == null) {
          byKademliaId = new Node(serverContext, peerInHandshake.getNodeId());
        } else {
          System.out.println(
              "found node in db: "
                  + byKademliaId.getNodeId().getKademliaId()
                  + " last seen: "
                  + Utils.formatDuration(System.currentTimeMillis() - byKademliaId.getLastSeen()));
        }
        byKademliaId.seen(peerInHandshake.ip, peerInHandshake.getPort(), false);
        if (peerInHandshake.isInitiatedByUs()) {
          // the announced port is only a claim, what we reached is the address we dialled
          byKademliaId.seen(peerInHandshake.ip, peerInHandshake.getDialledPort(), true);
        }
        target.setNode(byKademliaId);
      }

      return true;

    } finally {
      writeBufferLock.unlock();
    }
  }

  /**
   * How long after a connection was established a second, completed connection to the same node is
   * treated as a <em>simultaneous open</em> rather than as a reconnect (TD163).
   *
   * <p>Both ends of a simultaneous open establish their two sockets within about one round trip, so
   * a second of leeway is already generous; ten seconds is chosen so that a slow handshake still
   * falls inside the window on both ends, since the tie-break is only symmetric while both ends
   * classify the situation the same way. It has to stay far below any half-open detection horizon
   * ({@link Settings#pingTimeout} is 65 s): a peer that lost its socket and redials minutes later
   * must still be able to replace our stale connection, which is what the "newest wins" policy of
   * {@link Peer#setupConnectionForPeer(PeerInHandshake)} is for (T54).
   */
  static final long SIMULTANEOUS_OPEN_WINDOW_MS = 10_000;

  /**
   * The deterministic half of the duplicate-connection policy (TD163).
   *
   * <p>"Newest wins" resolves a duplicate connection, but not a <em>simultaneous</em> one: if two
   * nodes dial each other at the same time, both handshakes complete, each end adopts the socket
   * the other end has just closed, and both are left with nothing until the random {@code
   * OutboundHandler} interval breaks the symmetry (it took 7.5 minutes on the testnet on
   * 2026-09-03). Nothing in "newest wins" makes the two ends pick the <em>same</em> socket, because
   * each end sees a different one as the newest.
   *
   * <p>So when a live connection already exists and the second one is that fresh, the surviving
   * connection is the one <b>dialled by the lower {@link im.redpanda.identity.KademliaId}</b> — a
   * rule both ends evaluate on the same two inputs (who dialled, whose id is lower) and therefore
   * answer identically, whichever order the two handshakes complete in. The end whose dial loses
   * drops it and keeps the connection it has; the other end adopts the winner and closes its own
   * outbound in {@code setupConnectionForPeer}'s disconnect.
   *
   * <p>Not applied to light clients: they have no listening socket, so they can only ever be the
   * dialling side and a simultaneous open is impossible. Dropping their reconnect because we still
   * hold a fresh connection would cost them a round trip for nothing.
   */
  private boolean losesTheSimultaneousOpenTieBreak(Peer target, PeerInHandshake peerInHandshake) {
    if (!target.isConnected() || peerInHandshake.isLightClient() || target.isLightClient()) {
      return false;
    }
    long ageOfTheLiveConnection = System.currentTimeMillis() - target.connectedSince;
    if (ageOfTheLiveConnection >= SIMULTANEOUS_OPEN_WINDOW_MS) {
      // Not a simultaneous open but a reconnect onto a connection we still believe in: newest wins.
      return false;
    }
    if (ageOfTheLiveConnection < 0) {
      // The wall clock moved backwards (NTP step, VM resume) since the connection was established,
      // so its age is unknown and it may well be an old one. Fall back to "newest wins", the
      // policy that never refuses a reconnect (Copilot review, PR #359).
      return false;
    }
    KademliaId ourId = serverContext.getOwnNodeId();
    KademliaId theirId = peerInHandshake.getIdentity();
    if (ourId == null || theirId == null) {
      return false;
    }
    boolean weAreLower = Arrays.compareUnsigned(ourId.getBytes(), theirId.getBytes()) < 0;
    // The new connection survives iff it was dialled by the lower id.
    return peerInHandshake.isInitiatedByUs() != weAreLower;
  }

  /**
   * Closes a handshake connection nobody took ownership of: cancels its selector key and closes its
   * channel. Used on {@link #setupConnection}'s abort paths, where the {@link Peer} objects
   * involved either never adopted the channel or must not be torn down themselves.
   */
  private void dropHandshakeConnection(PeerInHandshake peerInHandshake) {
    if (peerInHandshake.getKey() != null) {
      peerInHandshake.getKey().cancel();
    }
    try {
      peerInHandshake.getSocketChannel().close();
    } catch (IOException closeEx) {
      Log.sentry(closeEx);
    }
  }

  /**
   * The one place a handshake ends in: removes it from {@link #peerInHandshakes} and gives its slot
   * in the cap on half-open handshakes back (T211). Called on completion ({@link
   * #setupConnection}), on every rejection ({@link #removeHandshakeIfClosed}), on a failed accept,
   * on eviction and by the reaper in {@code PeerJobs}. Idempotent: removing a handshake that is not
   * in the list, or releasing a slot that is not held (an outbound handshake, an evicted one, one
   * removed before), does nothing.
   */
  public void removePeerInHandshake(PeerInHandshake peerInHandshake) {
    peerInHandshakesLock.lock();
    try {
      peerInHandshakes.remove(peerInHandshake);
      halfOpenHandshakes().release(peerInHandshake);
    } finally {
      peerInHandshakesLock.unlock();
    }
  }
}
