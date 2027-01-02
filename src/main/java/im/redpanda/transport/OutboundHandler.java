package im.redpanda.transport;

import im.redpanda.core.Server;
import im.redpanda.core.ServerContext;
import im.redpanda.crypto.identity.Fingerprint;
import im.redpanda.crypto.identity.IdentitySpeaker;
import im.redpanda.identity.crypt.SecureRandoms;
import im.redpanda.ops.Log;
import im.redpanda.ops.Settings;
import im.redpanda.routing.graph.Node;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.UnknownHostException;
import java.nio.channels.SocketChannel;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

public class OutboundHandler extends Thread {

  long lastAddedKnownNodes;
  private final PeerList peerList;
  private final ServerContext serverContext;
  private final RepeatedFailureReport failures = new RepeatedFailureReport();

  public OutboundHandler(ServerContext serverContext) {
    this.peerList = serverContext.getPeerList();
    this.serverContext = serverContext;
  }

  /**
   * Marks a peer as being dialled by us, or refuses when it already has a connection.
   *
   * <p>All the guards in {@link #run()} work on an unsynchronised {@code snapshot()} of the peer
   * list, and the flags they read ({@code connected}, {@code isConnecting}) are mutated by the
   * selector thread. {@link Peer#setupConnectionForPeer(PeerInHandshake)} clears both while it
   * swaps a new connection in, so a snapshot taken inside that window shows an idle peer and the
   * whole chain of guards — including {@code alreadyConnectedToSameNodeId}, which additionally only
   * runs for candidates that carry a {@link im.redpanda.identity.KademliaId} — waves the dial
   * through (TD143). The redundant connection is then swapped in by the far side ("newest wins",
   * T54), which tears down the connection that had just been established, and the far side redials
   * in turn.
   *
   * <p>This is the last check before a socket is opened and the only one that is not a snapshot
   * read: it takes the peer's own {@code writeBufferLock}, the lock {@code
   * setupConnectionForPeer()} holds across the entire swap, so the window cannot be observed any
   * more.
   *
   * @return {@code true} if this peer is now ours to dial, {@code false} if it is already connected
   *     or connecting and must be left alone
   */
  static boolean claimForDial(final Peer peer) {
    peer.getWriteBufferLock().lock();
    try {
      if (peer.isConnected() || peer.isConnecting || peer.linkV24 != null || peer.droppedV24) {
        return false;
      }
      peer.retries++;
      peer.isConnecting = true;
      peer.setLastPongReceived(System.currentTimeMillis());
      return true;
    } finally {
      peer.getWriteBufferLock().unlock();
    }
  }

  /**
   * Takes back the attempt counted for one dial, on the peer and on the known node, never below
   * zero. For a dial that did not connect and is not to count as failed.
   */
  static void takeBackDialAttempt(ServerContext serverContext, Peer peer) {
    peer.getWriteBufferLock().lock();
    try {
      peer.retries = Math.max(0, peer.retries - 1);
    } finally {
      peer.getWriteBufferLock().unlock();
    }
    try {
      Node node = Node.getByKademliaId(serverContext, peer.getKademliaId());
      if (node != null) {
        node.takeBackRetry(peer.getIp(), peer.getPort());
      }
    } catch (RuntimeException | Error e) {
      // bookkeeping only, as when the attempt was counted
      serverContext
          .getOutboundHandler()
          .failures
          .failed("node lookup of " + peer.ip + ":" + peer.port, e);
    }
  }

  /**
   * Counts a dial as failed although it had connected, and so cleared the counter of the peer. In
   * memory only: the known node is not touched.
   *
   * @param attempts what the counter stood at when the dial succeeded
   */
  static void countFailedDial(Peer peer, int attempts, long now) {
    peer.getWriteBufferLock().lock();
    try {
      peer.retries = Math.max(peer.retries, Math.max(1, attempts));
      peer.foundAtFaultV24(peer.retries, now);
    } finally {
      peer.getWriteBufferLock().unlock();
    }
  }

  static boolean connectTo(ServerContext serverContext, final Peer peer) {

    // null with the protocol 24 switch off
    LinksV24 links =
        serverContext.isProtocol24() ? serverContext.getConnectionHandler().linksV24() : null;
    // without policy or key bundle the node does not dial, and the attempt is not counted
    if (links != null && !links.ready()) {
      return false;
    }

    if (!claimForDial(peer)) {
      // Lost the race against a connection that was being established for this peer anyway.
      // Reported as "no new connection", which only costs this pass a bit of its dial budget.
      Log.put("not dialing " + peer.ip + ":" + peer.port + ", it just got a connection", 70);
      return false;
    }

    try {
      Node byKademliaId = Node.getByKademliaId(serverContext, peer.getKademliaId());
      if (byKademliaId != null) {
        peer.retries = byKademliaId.incrRetry(peer.getIp(), peer.getPort());
        // todo if retries to high disconnect?
      }
      // the known node's count starts anew with every dial that connects, also one that was at
      // fault afterwards
      if (links != null) {
        peer.fadeFaultsV24(links.nanoTime());
      }
      if (peer.faultAttempts > 0) {
        peer.retries = Math.max(peer.retries, peer.faultAttempts + 1);
      }
    } catch (RuntimeException | Error e) {
      // the retry count is only bookkeeping; the dial itself must still happen
      serverContext
          .getOutboundHandler()
          .failures
          .failed("node lookup of " + peer.ip + ":" + peer.port, e);
    }

    if (links != null) {
      return links.dial(peer);
    }

    // The channel is owned by this method until the PeerInHandshake has taken it over; anything
    // that throws in between (unresolvable/invalid address, immediate connection refusal,
    // SecurityException, ...) used to leak the freshly opened SocketChannel, one file descriptor
    // per attempt. run() retries dead peers continuously, so this accumulated until exhaustion.
    SocketChannel open = null;
    boolean handedOver = false;
    try {
      open = SocketChannel.open();
      open.configureBlocking(false);

      boolean alreadyConnected = open.connect(new InetSocketAddress(peer.ip, peer.port));

      PeerInHandshake peerInHandshake = new PeerInHandshake(peer.ip, peer, open);
      serverContext.getConnectionHandler().addPeerInHandshake(peerInHandshake);
      // from here on the channel is closed by PeerInHandshake / Peer.disconnect()
      handedOver = true;

      /** Lets check if we have a nodeId and add it to the PeerInHandShake */
      if (peer.getNodeId() != null) {
        peerInHandshake.setNodeId(peer.getNodeId());
      }

      // addConnection() closes the channel and disconnects the peer when the selector
      // registration fails; reporting success in that case would suppress run()'s
      // `newConnections += 5` backoff, so the attempt is paced like any other failure.
      return peerInHandshake.addConnection(serverContext.getConnectionHandler(), alreadyConnected);
    } catch (UnknownHostException ex) {
      System.out.println("outgoing con failed, unknown host...");
    } catch (Exception ex) {
      ex.printStackTrace();
      Log.put("outgoing con failed... " + peer.ip, 0);
    } finally {
      if (!handedOver && open != null) {
        try {
          open.close();
        } catch (IOException closeEx) {
          closeEx.printStackTrace();
        }
      }
    }
    return false;
  }

  /**
   * Whether any peer in {@code peers} that carries this candidate's ip+port is connected or
   * connecting — the candidate itself included, since it is a member of that list.
   *
   * <p>This guard used to test {@code peer.isConnected() || peer.isConnecting} — the <b>candidate's
   * own</b> state, not the other object's — so it could never do what its name says. The candidate
   * is already known not to be connected two checks earlier, which reduced the whole loop to "is
   * the candidate itself connecting", and a second {@code Peer} object for an address we are
   * already connected to went straight to {@code connectTo()}.
   *
   * <p>That is one half of the node1&lt;-&gt;node2 reconnect storm observed on the testnet on
   * 2026-09-03 18:32-18:39 UTC (~25 redials/min, symmetric). {@link Settings#MIN_CONNECTIONS} is
   * 20, so on a 4-node network {@code actCons} never reaches it and {@code run()} never takes its
   * early {@code break}: it offers every dialable peer to the dial logic on every pass, and these
   * duplicate guards are the only thing standing between that and a permanent redial loop. Each
   * redundant dial completes a handshake and then <em>replaces</em> the live connection through the
   * T54 half-open swap in {@link Peer#setupConnectionForPeer(PeerInHandshake)}, which makes the far
   * side redial in turn.
   *
   * <p>Self-comparison is intentional and preserved: {@code peer} is in {@code peers}, so a
   * candidate that is itself already connecting still returns {@code true} exactly as before.
   */
  static boolean isAddressAlreadyInUse(List<Peer> peers, Peer candidate) {
    for (Peer other : peers) {
      if (candidate.equalsIpAndPort(other)
          && (other.isConnected() || other.isConnecting || other.linkV24 != null)) {
        return true;
      }
    }
    return false;
  }

  /**
   * Closes the link this node has dialled for {@code peer} if the node behind it has no live link:
   * the address is free for a new dial then, without waiting for the PONG timeout.
   */
  private static void closeDeadLink(LinksV24 links, Peer peer) {
    LinkV24 link = peer.linkV24;
    if (link != null && link.isEstablished() && !links.isLinkedTo(link.node())) {
      link.close("no sign of life, dialled again");
    }
  }

  /**
   * Whether this pass should stop offering peers to the dial logic.
   *
   * <p>{@link Settings#MIN_CONNECTIONS} is 20, which a network smaller than that can never reach.
   * The loop then never took its early break: it offered every dialable peer to the dial logic on
   * every pass, for ever, and the duplicate guards were the only thing between that and a permanent
   * redial loop — the standing pressure behind the reconnect storm of 2026-09-03 (TD142/TD144). It
   * also means the outbound thread does real work (sort, snapshot, guard chain) on every pass of a
   * network that has nothing left to dial.
   *
   * <p>So the effective minimum is additionally capped at the number of peers we could dial at all:
   * once every one of them has a connection or an attempt, there is nothing left to establish and
   * the pass ends here. That cannot starve the dial logic — the cap is only reached when no
   * dialable peer is left unconnected — and it cannot change behaviour on a network large enough to
   * reach {@code MIN_CONNECTIONS}, because there {@code dialableCons >= MIN_CONNECTIONS} implies
   * the first condition anyway.
   *
   * @param actCons connected plus connecting peers, light clients included (the count the
   *     MAX_CONNECTIONS logic works on)
   * @param dialableCons the same, restricted to peers we could dial
   * @param dialableKnown how many dialable peers we know
   */
  static boolean hasEnoughConnections(int actCons, int dialableCons, int dialableKnown) {
    if (actCons >= Settings.MIN_CONNECTIONS) {
      return true;
    }
    return dialableCons >= Math.min(Settings.MIN_CONNECTIONS, dialableKnown);
  }

  private static final long RESEED_INTERVAL_MS = 1000L * 60L * 10L;

  /** On protocol 24 the seeds are added again after this long, however long the list is. */
  private static final long RESEED_ALWAYS_MS = 1000L * 60L * 60L * 6L;

  /** Protocol 24: the time between two dials of an address whose retries are used up. */
  private static final long USED_UP_DIAL_NANOS = 1_000_000_000L * 60L;

  /** When this handler was made; package-private for tests. */
  long startedAt = System.currentTimeMillis();

  /**
   * How soon a reseed is retried when a seed name did not resolve. Without it a node that boots
   * before its resolver is ready (systemd without network-online, a container whose DNS is not up
   * yet) would sit without seeds for the full {@link #RESEED_INTERVAL_MS}; before T154a the name
   * was re-resolved on every dial attempt instead.
   */
  private static final long RESEED_RETRY_AFTER_DNS_FAILURE_MS = 1000L * 30L;

  private void reseed() {

    if (System.currentTimeMillis() - lastAddedKnownNodes < RESEED_INTERVAL_MS) {
      return;
    }

    lastAddedKnownNodes = System.currentTimeMillis();

    if (!addKnownNodes(peerList, Settings.knownNodes, DNS, serverContext.isProtocol24())) {
      lastAddedKnownNodes -= RESEED_INTERVAL_MS - RESEED_RETRY_AFTER_DNS_FAILURE_MS;
    }
  }

  /** Turns a configured seed host into the address string a {@link Peer} carries. */
  @FunctionalInterface
  interface HostResolver {
    String resolve(String host) throws UnknownHostException;
  }

  /** The production resolver. An IP literal comes back unchanged without a lookup. */
  static final HostResolver DNS = host -> InetAddress.getByName(host).getHostAddress();

  /**
   * Adds the configured seeds to the peer list, with host names resolved to IP literals (T154a).
   *
   * <p>The peer list identifies an address by its string ({@code ip + ":" + port}), and so does
   * every guard that keeps us from holding two objects for one endpoint: {@code PeerList.add}'s
   * address branch, which lets a re-added seed collapse onto the peer that already owns the
   * address, and {@link #isAddressAlreadyInUse}. A seed kept as {@code node.example.org} never
   * matches the same node known as {@code 203.0.113.7} — from its inbound connection, from
   * peer-list gossip or from disk — so every reseed (every 10 minutes while the list is small, i.e.
   * permanently on a two-node network) would put an id-less duplicate next to it, dial it, and the
   * completed handshake would merge into the owner by identity and replace its live connection
   * ("newest wins", T54). An owner that kept the name as its address would additionally never be
   * gossiped: {@code Utils.isPlausibleAdvertisedAddress} only lets IP literals through, so light
   * clients and other nodes would never learn the seed from us. Resolving here avoids all of that.
   *
   * <p>A reseed happens while fewer than five addresses are known. With protocol 24 an address that
   * has used up its retries does not count, so that addresses kept for an earlier link do not hold
   * the seeds back, and the seeds are added every six hours besides.
   *
   * <p>Runs on the outbound thread, never the selector, and only once per reseed; the dial itself
   * resolved names on this thread already ({@code new InetSocketAddress(ip, port)}). The answer is
   * taken fresh on every reseed, so a re-pointed record yields a new placeholder then. It does not
   * move the address of a peer that is already identified under the old IP (e.g. restored from
   * disk): {@code PeerList.adoptAddress} only fills gaps, so that peer keeps dialling the old IP
   * until its retries evict it, after which the next reseed brings the new one. A name that does
   * not resolve is skipped; {@code reseed()} then retries after a short delay.
   *
   * @return {@code false} if at least one seed could not be resolved
   */
  static boolean addKnownNodes(PeerList peerList, String[] knownNodes, HostResolver resolver) {
    return addKnownNodes(peerList, knownNodes, resolver, false);
  }

  /**
   * @param protocol24 whether the port behind a bracketed IPv6 address counts, which without it
   *     such a seed does not have, and whether an address is stored in the form of {@link
   *     AddressBookV24#normalize}
   */
  static boolean addKnownNodes(
      PeerList peerList, String[] knownNodes, HostResolver resolver, boolean protocol24) {
    boolean allResolved = true;
    // No lock around the loop (T115): PeerList.add() takes the write lock itself and is atomic
    // per peer, which is all this needs — the seeds are independent and a concurrent add of the
    // same address is handled by add()'s own duplicate check.
    for (String hostport : knownNodes) {
      if (hostport.contains("[")) {
        // todo add port with the protocol 24 switch off
        String[] split = hostport.split("]");
        String ipv6 = split[0].substring(1);
        int port =
            protocol24 && split.length > 1
                ? Integer.parseInt(split[1].substring(1))
                : SeedPins.DEFAULT_IPV6_SEED_PORT;
        peerList.add(new Peer(protocol24 ? AddressBookV24.normalize(ipv6) : ipv6, port));
        continue;
      }

      String[] split = hostport.split(":");
      String host = split[0];
      int port = Integer.parseInt(split[1]);

      String ip;
      try {
        ip = resolver.resolve(host);
      } catch (UnknownHostException | RuntimeException e) {
        // RuntimeException too: reseed() runs unguarded in run(), so anything a resolver throws
        // (SecurityException, a custom InetAddressResolverProvider) would end the outbound thread.
        Log.put("could not resolve known node " + host + ": " + e, 20);
        allResolved = false;
        continue;
      }

      peerList.add(new Peer(protocol24 ? AddressBookV24.normalize(ip) : ip, port));
    }
    return allResolved;
  }

  @Override
  public void run() {

    final String orgName = getName();
    setName(orgName + " - OutboundThread");

    while (!Server.isShuttingDown()) {

      if (!round()) {
        continue;
      }

      try {
        pauseBetweenRounds();

      } catch (InterruptedException ex) {
        Thread.currentThread().interrupt();
      }
    }
  }

  /** The wait after a round; package-private so tests can run the loop without it. */
  void pauseBetweenRounds() throws InterruptedException {
    sleep(1000 + SecureRandoms.nextInt(3000));
  }

  /**
   * One round that survives errors; package-private for tests.
   *
   * @return false if the list could not be sorted and the pass was skipped
   */
  boolean round() {
    boolean sorted = true;
    try {
      if (addressPeers() < 5
          || (serverContext.isProtocol24()
              && System.currentTimeMillis() - Math.max(startedAt, lastAddedKnownNodes)
                  >= RESEED_ALWAYS_MS)) {
        reseed();
      }
      sorted = runOnce();
    } catch (Throwable e) {
      // an error must not end the thread: nothing would be dialled again
      failures.failed("outbound round", e);
    }
    failures.endRound();
    return sorted;
  }

  /**
   * The entries of the peer list. With protocol 24 only the addresses that are still worth dialling
   * count: not the service peers, and not an address that has used up its retries and is kept
   * because it had a link a short while ago.
   */
  private long addressPeers() {
    if (!serverContext.isProtocol24()) {
      return peerList.size();
    }
    return peerList.snapshot().stream()
        .filter(peer -> !(peer instanceof ServicePeerV24) && !hasUsedUpRetries(peer))
        .count();
  }

  /** Whether the dials of this address have failed often enough to remove it. */
  static boolean hasUsedUpRetries(Peer peer) {
    return (peer.retries > 10 || (peer.getKademliaId() == null && peer.retries >= 5))
        && peer.ping != -1;
  }

  /**
   * One pass over the peer list: dials what is missing and drops what failed too often.
   * Package-private for tests.
   *
   * @return false if the list could not be sorted and the pass was skipped
   */
  boolean runOnce() {

    if (serverContext.isProtocol24()) {
      return runOnceV24();
    }

    ArrayList<Peer> peersToRemove = new ArrayList<>();

    try {
      peerList.sortByPriority();
    } catch (IllegalArgumentException e) {
      // "Comparison method violates its general contract": a peer's priority depends on mutable
      // state, so a concurrent change can make TimSort bail out. Skip this round.
      try {
        sleep(200);
      } catch (InterruptedException ex) {
        Log.putCritical(ex);
      }
      return false;
    }

    // T87: snapshot under the read lock, then iterate WITHOUT holding it. The loop below calls
    // connectTo() (socket open + connect, and peer.disconnect() when the selector registration
    // fails) and peer.disconnect("max cons") — both take a peer's writeBufferLock. Holding the
    // peer list read lock across that inverts the documented lock order (see PeerList): the
    // selector thread holds a peer's writeBufferLock in ConnectionHandler.setupConnection() and
    // then takes the peer list WRITE lock, so the two could deadlock — and a wedged selector
    // takes the whole node down. Independently of that, this loop did network I/O under the read
    // lock, which starves the selector's writer for as long as a connect attempt takes.
    //
    // Same reasoning and same shape as TD026 in PeerJobs.runOnce(): the copy keeps the iteration
    // CME-safe exactly as the held lock did, and nothing in the loop touches the peer list
    // itself, only the Peer objects, which this lock never guarded.
    List<Peer> peers = peerList.snapshot();

    int actCons = 0;
    int connectingCons = 0;
    int newConnections = 0;
    // TD144: the same two counts restricted to peers we could dial at all. They feed the
    // dialable-peer cap in hasEnoughConnections(), not the MIN_CONNECTIONS comparison, which
    // keeps working on actCons as before. Inbound-only peers — above all light clients, which
    // announce port 0 — can never be the result of a dial, so neither side of that cap may
    // count them: they would otherwise make "we know 3 dialable peers and have 3 connections"
    // true without a single one of those three being connected.
    int dialableKnown = 0;
    int dialableCons = 0;
    // null with the protocol 24 switch off
    LinksV24 links =
        serverContext.isProtocol24()
            ? serverContext.getConnectionHandler().startedLinksV24()
            : null;
    Set<Fingerprint> countedNodes = new HashSet<>();
    for (Peer peer : peers) {
      if (peer instanceof ServicePeerV24) {
        // counted below, once for a node that no address stands for
        continue;
      }
      // over protocol 24 connections count by node: its further addresses are no further ones
      Fingerprint node = links == null ? null : peer.nodeAtAddressV24(links.nanoTime());
      boolean linked = node != null && links.isAliveTo(node);
      if (linked) {
        // whichever side has dialled that link
        peer.linkedV24(links.nanoTime());
        if (!countedNodes.add(node)) {
          continue;
        }
      }
      boolean dialable = peer.isDialable();
      if (dialable) {
        dialableKnown++;
      }
      // a dialled link without a sign of life is none: it must not end the pass before its peer
      if (peer.isConnected() || linked) {
        actCons++;
        if (dialable) {
          dialableCons++;
        }
      } else if (peer.isConnecting) {
        connectingCons++;
        if (dialable) {
          dialableCons++;
        }
      }
    }

    for (Peer peer : peers) {
      Fingerprint node = peer.fingerprintOfNodeV24();
      if (node != null && links != null && links.isAliveTo(node) && countedNodes.add(node)) {
        actCons++;
      }
    }

    actCons += connectingCons;
    int cnt = 0;
    for (Peer peer : peers) {

      cnt++;

      if (newConnections >= 10) {
        break;
      }

      if (hasEnoughConnections(actCons, dialableCons, dialableKnown)) {

        Log.put("peers " + actCons + " are enough...", 300);

        if (cnt == 1 && actCons >= Settings.MAX_CONNECTIONS) {
          for (Peer p1 : peers) {
            if (p1.isConnected() || p1.hasEstablishedLinkV24()) {
              p1.disconnect("max cons");

              System.out.println("closed one connection...");

              break;
            }
          }
        }
        break;
      }

      if (peer instanceof ServicePeerV24) {
        // it has no address, and it leaves with its last link
        continue;
      }

      if (!peer.isDialable()) {
        // Nothing to connect to. Note this skip happens before the retry-based removal below,
        // so such a peer could never be evicted here - PeerJobs does it instead (T86).
        continue;
      }

      if (peer.isConnected()) {
        continue;
      }

      // an address found to be this node's own, configured again meanwhile
      if (links != null && links.addresses().isOwn(peer.ip, peer.port)) {
        peersToRemove.add(peer);
        continue;
      }

      if (links != null) {
        closeDeadLink(links, peer);
      }

      if (isAddressAlreadyInUse(peers, peer)) {
        continue;
      }

      // the node at this address has a link already, whichever side has dialled it
      Fingerprint atAddress = links == null ? null : peer.nodeAtAddressV24(links.nanoTime());
      if (atAddress != null && links.isLinkedTo(atAddress)) {
        continue;
      }

      boolean alreadyConnectedToSameNodeId = false;
      // The id check is only an optimisation: equalsNodeId() is false whenever either side has
      // no KademliaId, so a candidate without one can never match here anyway. Such a candidate
      // is covered by isAddressAlreadyInUse() above, and everything this loop can miss because
      // it reads an unsynchronised snapshot is caught by claimForDial() (TD143).
      if (peer.getKademliaId() != null) {
        // already connected to same trusted node?
        for (Peer p2 : peers) {

          if (alreadyConnectedToSameNodeId) {
            break;
          }

          if (!p2.isConnected() && !p2.isConnecting) {
            continue;
          }

          if (peer.equalsNodeId(p2)) {
            alreadyConnectedToSameNodeId = true;
            break;
          }
        }
      }

      if (alreadyConnectedToSameNodeId) {
        Log.put("Do not connect to this peer, already connected to same KadId...", 70);
        continue;
      }

      if (peer.isConnected() || peer.isConnecting) {
        continue;
      }

      // over protocol 24 an outage closes the links within seconds and every dial in it fails
      boolean kept =
          links != null
              && (peer.wasLinkedV24Recently(links.nanoTime())
                  || peer.wasRestoredV24Recently(links.nanoTime()));
      if (hasUsedUpRetries(peer) && !kept) {
        peersToRemove.add(peer);

        if (peer.retries < 200) {

          Log.put("removed peer from peerList, too many retries: " + peer.ip + ":" + peer.port, 20);

        } else {
          // we do not have to remove peers here because every peer in peerlist should not
          // be in the db!

          Log.put("removed peer permanently, too many retries: " + peer.ip + ":" + peer.port, 20);
        }

        continue;
      }
      peer.ping = 0;

      if (peer.connectAble != -1) {

        Log.put("try to connect to new node: " + peer.ip + ":" + peer.port, 150);

        boolean success;
        try {
          success = connectTo(serverContext, peer);
        } catch (Throwable e) {
          // one bad peer must not keep the ones behind it from being dialled
          failures.failed("dial of " + peer.ip + ":" + peer.port, e);
          success = false;
        }
        actCons++;
        newConnections++;
        if (!success) {
          // if the connect method was not successful we had to wait longer than normally,
          // thus we should release the peerlist lock sooner...
          newConnections += 5;
        }
      } else {
        System.out.println(
            "connect state: " + peer.connectAble + " -- " + peer.ip + ":" + peer.port);
      }
    }

    for (Peer toRemove : peersToRemove) {
      peerList.remove(toRemove);
    }
    peersToRemove.clear();
    return true;
  }

  /**
   * The pass on protocol 24: {@link NeighborsV24} says which addresses to dial and which own link
   * to close. There is no minimum and no maximum of connections.
   */
  private boolean runOnceV24() {
    LinksV24 links = serverContext.getConnectionHandler().linksV24();
    List<Peer> peers = new ArrayList<>(peerList.snapshot());
    List<Peer> peersToRemove = new ArrayList<>();
    for (Peer peer : peers) {
      // whichever side has dialled that link
      Fingerprint node = peer.nodeAtAddressV24(links.nanoTime());
      if (node != null && links.isAliveTo(node)) {
        peer.linkedV24(links.nanoTime());
      }
      if (!peer.isDialable() || peer.isConnected()) {
        continue;
      }
      // an address found to be this node's own, configured again meanwhile
      if (links.addresses().isOwn(peer.ip, peer.port)) {
        peersToRemove.add(peer);
        continue;
      }
      closeDeadLink(links, peer);
    }

    List<Peer> candidates = new ArrayList<>(peers);
    candidates.removeAll(peersToRemove);
    Optional<Fingerprint> own = links.speaker().map(IdentitySpeaker::fingerprint);
    List<Peer> toDial =
        own.map(
                self ->
                    links
                        .neighbors()
                        .choose(self, candidates, links.linkedNodes(), links.dialledNodes().size()))
            .orElse(candidates);

    int newConnections = 0;
    for (Peer peer : toDial) {
      if (!peer.isDialable() || peer.isConnected()) {
        continue;
      }
      if (isAddressAlreadyInUse(peers, peer)) {
        continue;
      }
      // the node at this address has a link already, whichever side has dialled it
      Fingerprint atAddress = peer.nodeAtAddressV24(links.nanoTime());
      if (atAddress != null && links.isLinkedTo(atAddress)) {
        continue;
      }
      if (peer.getKademliaId() != null
          && peers.stream()
              .anyMatch(p -> (p.isConnected() || p.isConnecting) && peer.equalsNodeId(p))) {
        continue;
      }
      if (peer.isConnecting) {
        continue;
      }
      // an outage closes the links within seconds and every dial in it fails
      boolean kept =
          peer.wasLinkedV24Recently(links.nanoTime())
              || peer.wasRestoredV24Recently(links.nanoTime());
      if (hasUsedUpRetries(peer) && !kept) {
        peersToRemove.add(peer);
        Log.put("removed peer from peerList, too many retries: " + peer.ip + ":" + peer.port, 20);
        continue;
      }
      if (newConnections >= 10 || peer.connectAble == -1) {
        continue;
      }
      // kept for an earlier link although its retries are used up: tried now and then only
      if (hasUsedUpRetries(peer)) {
        Long last = peer.usedUpDialV24Nanos;
        if (last != null && links.nanoTime() - last < USED_UP_DIAL_NANOS) {
          continue;
        }
        peer.usedUpDialV24Nanos = links.nanoTime();
      }
      peer.ping = 0;
      boolean success;
      try {
        success = connectTo(serverContext, peer);
      } catch (Throwable e) {
        // one bad peer must not keep the ones behind it from being dialled
        failures.failed("dial of " + peer.ip + ":" + peer.port, e);
        success = false;
      }
      // a dial that did not even start slows the pass down
      newConnections += success ? 1 : 6;
    }

    links.closeOneUnwanted();
    peersToRemove.forEach(peerList::remove);
    return true;
  }
}
