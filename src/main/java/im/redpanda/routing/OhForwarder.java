package im.redpanda.routing;

import im.redpanda.core.ServerContext;
import im.redpanda.dht.PeerComparator;
import im.redpanda.identity.KademliaId;
import im.redpanda.mailbox.AckPath;
import im.redpanda.mailbox.OhId;
import im.redpanda.mailbox.OhResolveJob;
import im.redpanda.mailbox.OutboundService;
import im.redpanda.mailbox.ReturnPath;
import im.redpanda.mailbox.RoutingAckSender;
import im.redpanda.ops.Job;
import im.redpanda.routing.graph.Node;
import im.redpanda.routing.graph.NodeEdge;
import im.redpanda.routing.graph.NodeStore;
import im.redpanda.transport.Peer;
import im.redpanda.transport.PeerList;
import java.math.BigInteger;
import java.util.Arrays;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.Lock;
import lombok.extern.slf4j.Slf4j;

/**
 * MS02b cross-node OH delivery (Option A): a FlaschenpostPut whose {@code oh_id} is not registered
 * locally is forwarded toward the OH host node — resolved via the DHT announce record (see {@code
 * OhDht}) — with the {@code oh_id} preserved on every hop, so the destination node deposits into
 * the correct mailbox exactly as for a directly connected sender.
 *
 * <p>Loop protection: every forward increments {@code hop_count}; packets that arrive at the hop
 * limit are dropped. Delivery is best-effort (like the rest of the flaschenpost layer).
 */
@Slf4j
public final class OhForwarder {

  /** Maximum number of node-to-node forwards before a packet is dropped. */
  public static final int MAX_HOPS = 3;

  /**
   * Delay before the single retry of a deposit whose first host resolution failed. Chosen to cover
   * the observed race window: a light client whose OH registration was cut off re-registers after
   * its 10 s response timeout, so by retry time the OH is registered (and announced) again.
   */
  static final long RETRY_DELAY_MS = 15_000;

  /**
   * Cap on concurrently parked deposits awaiting their retry. Each payload is at most {@link
   * im.redpanda.mailbox.OutboundMailboxStore#MAX_ITEM_BYTES} (pre-checked by the caller), so the
   * buffer is memory-bounded at ~4 MiB; the single fixed-delay retry doubles as the TTL.
   */
  static final int MAX_PENDING_RETRIES = 64;

  /** Number of currently parked deposits. Package-private for tests. */
  static final AtomicInteger pendingRetries = new AtomicInteger();

  /**
   * Everything needed to re-attempt a deposit after a failed host resolution. {@code returnPath}
   * keeps the raw wire bytes (forwarded verbatim), {@code ackPath} the parsed copy that decides
   * whether a drop can R-ACK (both may be {@code null}).
   */
  record PendingDeposit(
      OhId ohId,
      byte[] content,
      int hopCount,
      byte[] sessionTag,
      byte[] returnPath,
      AckPath ackPath,
      KademliaId from) {

    /** A deposit that no node passed to us. */
    PendingDeposit(
        OhId ohId,
        byte[] content,
        int hopCount,
        byte[] sessionTag,
        byte[] returnPath,
        AckPath ackPath) {
      this(ohId, content, hopCount, sessionTag, returnPath, ackPath, null);
    }
  }

  private OhForwarder() {}

  /**
   * Forwards a deposit for a non-local OH toward its host node, preserving an MS05 reverse-garlic
   * session tag (or {@code null}/empty for untagged deposits). Resolution result and routing happen
   * asynchronously (the DHT lookup is randomized-delayed against profiling).
   *
   * @param hopCount the hop count the packet arrived with
   * @return {@code true} if forwarding was initiated (hop budget available), {@code false} if the
   *     packet was dropped at the hop limit
   */
  public static boolean forward(
      ServerContext serverContext, OhId ohId, byte[] content, int hopCount, byte[] sessionTag) {
    return forward(serverContext, ohId, content, hopCount, sessionTag, null);
  }

  /**
   * Forwards a deposit for a non-local OH toward its host node, additionally preserving an MS06
   * return-path block (or {@code null}/empty when no R-ACK was requested) so the host node can send
   * the {@code RoutingAck} after its deposit decision. See {@link #forward(ServerContext, OhId,
   * byte[], int, byte[])} for the forwarding semantics.
   *
   * @param hopCount the hop count the packet arrived with
   * @return {@code true} if forwarding was initiated (hop budget available), {@code false} if the
   *     packet was dropped at the hop limit
   */
  public static boolean forward(
      ServerContext serverContext,
      OhId ohId,
      byte[] content,
      int hopCount,
      byte[] sessionTag,
      byte[] returnPath) {
    return forward(serverContext, ohId, content, hopCount, sessionTag, returnPath, null);
  }

  /**
   * As {@link #forward(ServerContext, OhId, byte[], int, byte[], byte[])}, for a packet that came
   * from the node {@code from} (or {@code null}); on protocol 24 it is not passed back there.
   */
  public static boolean forward(
      ServerContext serverContext,
      OhId ohId,
      byte[] content,
      int hopCount,
      byte[] sessionTag,
      byte[] returnPath,
      KademliaId from) {
    if (hopCount >= MAX_HOPS) {
      // Hop-limit drop. This is the ONLY drop point that returns false, i.e. reports the drop
      // back to the synchronous caller. The caller (MailboxDepositPolicy#handlePut)
      // is still able to answer the peer here and sends the HANDLE_EXPIRED R-ACK itself, so we
      // MUST NOT ack here — doing so would double-ack the packet. All drops that happen inside the
      // asynchronous resolve callbacks below (resolve failure, no route) are the opposite case: the
      // caller has already answered OK and can no longer ack, so those paths ack here instead.
      log.debug("dropping FlaschenpostPut for unknown OH at hop limit {}", hopCount);
      RoutingDrops.FORWARD_HOP_LIMIT.record(serverContext);
      return false;
    }
    // Parse the MS06 return path once for the R-ACK. The raw bytes are still forwarded verbatim on
    // the wire (routeToNode below); this parsed copy only decides whether an async drop can ack.
    // A malformed/absent block yields null → keep the pre-MS06 silent-drop behavior.
    AckPath ackPath = ackPathOf(serverContext, returnPath);
    PendingDeposit deposit =
        new PendingDeposit(ohId, content, hopCount, sessionTag, returnPath, ackPath, from);
    OhResolveJob.resolve(
        serverContext,
        ohId,
        record ->
            routeToNode(serverContext, new KademliaId(record.getNodeId().toByteArray()), deposit),
        () -> onResolveFailed(serverContext, deposit, false));
    return true;
  }

  /**
   * The path to ack along. On protocol 24 it is null as well if the path is not usable at this
   * moment, when the put is taken: the deposit goes on without an ack.
   */
  static AckPath ackPathOf(ServerContext serverContext, byte[] returnPath) {
    if (!serverContext.isProtocol24()) {
      return parseAckPath(returnPath);
    }
    if (returnPath == null || returnPath.length == 0) {
      return null;
    }
    AckPath path = AckPath.parseExact(serverContext, returnPath);
    return path != null && ReverseGarlic.isUsable(serverContext, path) ? path : null;
  }

  /**
   * Parses the raw return-path bytes into a {@link ReturnPath} for R-ACK purposes. Returns {@code
   * null} when no return path was carried or the block is malformed — in both cases the caller
   * keeps the silent-drop behavior (there is nobody safe to ack).
   */
  static ReturnPath parseAckPath(byte[] returnPath) {
    if (returnPath == null || returnPath.length == 0) {
      return null;
    }
    return ReturnPath.parseExact(returnPath);
  }

  /**
   * Async resolve-failure handling. A first failure does NOT drop: the announce record of a freshly
   * (re-)registered OH may simply not exist yet — the observed failure mode is a light client whose
   * registration was cut off mid-connection, re-registering ~10 s later while the sender's deposit
   * already arrived (T32). The deposit is parked for a single delayed retry instead (bounded
   * buffer, see {@link #MAX_PENDING_RETRIES}).
   *
   * <p>Only the retry's failure ({@code finalAttempt}) or a full buffer drops for real. The sender
   * was already answered OK by the caller, so the drop sends exactly one {@code HANDLE_EXPIRED} ack
   * when the deposit carried a valid return path (see the double-ack invariant in {@link
   * #forward(ServerContext, byte[], byte[], int, byte[], byte[])}); otherwise a plain silent drop.
   */
  static void onResolveFailed(
      ServerContext serverContext, PendingDeposit deposit, boolean finalAttempt) {
    if (!finalAttempt && parkForRetry(serverContext, deposit)) {
      return;
    }
    log.debug("OH host resolution failed, dropping forwarded deposit");
    RoutingDrops.FORWARD_HOST_UNKNOWN.record(serverContext);
    if (deposit.ackPath() != null) {
      RoutingAckSender.send(
          serverContext, deposit.ackPath(), RoutingAckSender.STATUS_HANDLE_EXPIRED);
    }
  }

  /**
   * Parks the deposit for one delayed retry. Returns {@code false} when the bounded buffer is full
   * — the caller then drops immediately (pre-retry behavior).
   */
  private static boolean parkForRetry(ServerContext serverContext, PendingDeposit deposit) {
    if (pendingRetries.incrementAndGet() > MAX_PENDING_RETRIES) {
      pendingRetries.decrementAndGet();
      log.debug("pending-deposit buffer full, dropping without retry");
      return false;
    }
    try {
      new RetryDepositJob(serverContext, deposit).start();
    } catch (RuntimeException e) {
      // scheduling failed (e.g. executor shutting down) — undo the reservation so the buffer
      // cannot leak full, and let the caller fall back to the immediate final drop
      pendingRetries.decrementAndGet();
      log.debug("failed to schedule deposit retry, dropping: {}", e.getMessage());
      return false;
    }
    return true;
  }

  /**
   * The delayed retry: tries the local deposit first — the observed race is the OH (re-)registering
   * on THIS node right after the failed resolve, which needs no announce record at all — then
   * resolves again. The second resolve failure is final.
   */
  static void retryDeposit(ServerContext serverContext, PendingDeposit deposit) {
    if (depositLocally(serverContext, deposit)) {
      return;
    }
    OhResolveJob.resolve(
        serverContext,
        deposit.ohId(),
        record ->
            routeToNode(serverContext, new KademliaId(record.getNodeId().toByteArray()), deposit),
        () -> onResolveFailed(serverContext, deposit, true));
  }

  /**
   * Attempts the local deposit for a parked or self-resolved packet. Returns {@code true} when the
   * deposit was decided here (stored or terminally rejected, with the matching R-ACK when a return
   * path was carried), {@code false} when the OH is unknown locally and the caller should keep
   * resolving/routing.
   */
  private static boolean depositLocally(ServerContext serverContext, PendingDeposit deposit) {
    OutboundService outboundService = serverContext.getOutboundService();
    if (outboundService == null) {
      return false;
    }
    OutboundService.DepositResult decided =
        outboundService.depositLater(
            deposit.ohId(),
            deposit.content(),
            deposit.sessionTag(),
            (result, failure) -> {
              if (failure != null) {
                log.debug("deposit of a forwarded packet failed", failure);
              } else if (deposit.ackPath() != null) {
                RoutingAckSender.sendFor(serverContext, deposit.ackPath(), result);
              }
            });
    return decided != OutboundService.DepositResult.NOT_FOUND;
  }

  /**
   * Routes the packet toward {@code targetNodeId}: deposited locally if the record points at this
   * node itself (the OH registered here between the local NOT_FOUND check and the resolve
   * callback), directly if connected, otherwise via the cheapest next hop in the weighted node
   * graph (same selection as garlic routing).
   */
  static void routeToNode(
      ServerContext serverContext, KademliaId targetNodeId, PendingDeposit deposit) {
    KademliaId self = serverContext.getOwnNodeId();
    if (self != null && targetNodeId.equals(self)) {
      if (!depositLocally(serverContext, deposit) && deposit.ackPath() != null) {
        // announce points at us but the OH is not registered here (expired/revoked) — final drop
        RoutingAckSender.send(
            serverContext, deposit.ackPath(), RoutingAckSender.STATUS_HANDLE_EXPIRED);
      }
      return;
    }
    Peer nextPeer = selectNextPeerForDeposit(serverContext, targetNodeId, deposit.from());
    if (nextPeer != null) {
      boolean queued =
          GMParser.sendFpToPeer(
              nextPeer,
              deposit.content(),
              deposit.ohId(),
              deposit.hopCount() + 1,
              deposit.sessionTag(),
              deposit.returnPath());
      // protocol 23 drops without an answer
      if (queued || !serverContext.isProtocol24()) {
        return;
      }
      RoutingDrops.FORWARD_NOT_QUEUED.record(serverContext);
    } else {
      RoutingDrops.FORWARD_NO_ROUTE.record(serverContext);
    }
    // Resolved the host node but could not pass the deposit on: another async drop after the caller
    // already answered OK. Ack HANDLE_EXPIRED (best available status) so the sender does not wait
    // out its timeout. This runs only on the resolve-SUCCESS branch, mutually exclusive with the
    // resolve-failure ack in onResolveFailed, so still exactly one ack per packet.
    if (deposit.ackPath() != null) {
      RoutingAckSender.send(
          serverContext, deposit.ackPath(), RoutingAckSender.STATUS_HANDLE_EXPIRED);
    }
  }

  /** One-shot job holding a parked deposit until its single delayed retry fires. */
  static class RetryDepositJob extends Job {

    private final PendingDeposit deposit;

    RetryDepositJob(ServerContext serverContext, PendingDeposit deposit) {
      // skipImminentRun: only the delayed run does work, mirroring OhResolveJob.DelayedSearchJob
      super(serverContext, RETRY_DELAY_MS, false, true);
      this.deposit = deposit;
    }

    @Override
    public void init() {
      // no setup needed
    }

    @Override
    public void work() {
      try {
        pendingRetries.decrementAndGet();
        retryDeposit(serverContext, deposit);
      } finally {
        done();
      }
    }
  }

  /**
   * Whether a packet can go through this peer: on protocol 23 a peer with a node in the graph, on
   * protocol 24 a node with a link.
   */
  static boolean isForwardable(ServerContext serverContext, Peer peer) {
    return serverContext.isProtocol24() ? peer.isAttachedNodeV24() : peer.hasNode();
  }

  /**
   * Selects the next peer toward {@code targetNodeId}: the target itself if directly connected,
   * otherwise the cheapest next hop in the weighted node graph, otherwise the greedy Kademlia step
   * (only if it makes strict forward progress; on protocol 24 measured by the full XOR distance).
   * Used by the MS04 Flaschenpost v2 relay routing.
   *
   * @return the selected peer or {@code null} if no usable route exists (best-effort drop)
   */
  static Peer selectNextPeer(ServerContext serverContext, KademliaId targetNodeId) {
    return selectNextPeer(serverContext, targetNodeId, false, null);
  }

  /**
   * As {@link #selectNextPeer(ServerContext, KademliaId)} for a deposit, whose way {@link
   * #MAX_HOPS} bounds: on protocol 24, which has no node graph, it goes to the node nearest to the
   * target other than {@code from}, also if that one is not closer than we are.
   */
  static Peer selectNextPeerForDeposit(
      ServerContext serverContext, KademliaId targetNodeId, KademliaId from) {
    return selectNextPeer(serverContext, targetNodeId, serverContext.isProtocol24(), from);
  }

  private static Peer selectNextPeer(
      ServerContext serverContext,
      KademliaId targetNodeId,
      boolean boundedByHops,
      KademliaId from) {
    PeerList peerList = serverContext.getPeerList();

    Peer direct = peerList.get(targetNodeId);
    // a deposit of protocol 24 does not go back to where it came from, not even to its target
    if (direct != null && direct.isConnected() && !(boundedByHops && targetNodeId.equals(from))) {
      return direct;
    }

    // Tie-break equal XOR distances by KademliaId so the TreeSet never collapses distinct peers.
    // The tie-break compares the FULL 160-bit id. It used to compare KademliaId.toString(), which
    // is a debug label of the first 10 Base58 characters only — so the comparator chain did not
    // actually guarantee the property this comment claims: two distinct peers sharing that prefix
    // would compare 0 and the second would be dropped from the candidate set. Today the primary
    // comparator saves it (XOR against a fixed key is injective, so distinct ids can never tie),
    // which is why no deposit was ever misrouted by this — but the safety net was resting on the
    // very thing it exists to back up. Same class of defect as H1 in KademliaId.equals (#281):
    // a shortened id is a label, not an identity. Raw bytes are exact and avoid a full Base58
    // encoding on the forwarding path.
    TreeSet<Peer> candidates =
        new TreeSet<>(
            new PeerComparator(targetNodeId)
                .thenComparing(peer -> peer.getKademliaId().getBytes(), Arrays::compareUnsigned));
    for (Peer p : peerList.snapshot()) {
      // same candidate filter as garlic routing: connected full nodes with known node id
      if (p.getNodeId() == null
          || !p.isConnected()
          || !isForwardable(serverContext, p)
          || p.isLightClient()) {
        continue;
      }
      candidates.add(p);
    }

    if (candidates.isEmpty()) {
      log.debug("no candidate peer to forward toward {}", targetNodeId);
      return null;
    }

    // Graph routing needs our own Node, which is wired late during startup — fall back to the
    // greedy Kademlia step below until it is available.
    Node self = serverContext.getNode();
    if (self != null) {
      // maintainNodes() restructures the graph under the NodeStore write lock (Sentry
      // REDPANDAJ-2DW/2E5 fix). selectBestRoutePeer() walks it with containsVertex/getEdge/
      // getEdgeWeight plus a full Dijkstra traversal, so it needs the read lock here — exactly
      // like the other caller in GMParser.route(). Without it a concurrent removeVertex/addEdge
      // yields a CME (dropped OH/garlic message) or an inconsistent path.
      // The peer-list read lock above is already released, so no lock is nested here; the
      // established order elsewhere (NodeStore -> PeerList, see NodeStore.addServerEdges) is
      // therefore not violated.
      // The NodeStore reference is resolved ONCE and lock, target lookup and graph all come from
      // it: NodeStore.saveToDisk() replaces serverContext's NodeStore on its recovery path, so
      // re-reading getNodeStore() per access could guard one store while traversing another's
      // graph, defeating the mutual exclusion this lock exists for.
      NodeStore nodeStore = serverContext.getNodeStore();
      Lock nodeStoreLock = nodeStore.getReadWriteLock().readLock();
      GMParser.RouteSelection selection;
      nodeStoreLock.lock();
      try {
        Node targetNode = nodeStore.get(targetNodeId);
        org.jgrapht.Graph<Node, NodeEdge> graph = nodeStore.getNodeGraph();
        selection =
            GMParser.selectBestRoutePeer(
                graph, self, candidates, targetNode, GMParser.MAX_ROUTE_WEIGHT);
      } finally {
        nodeStoreLock.unlock();
      }

      if (selection.peer() != null) {
        return selection.peer();
      }
    }

    // No graph route — greedy Kademlia fallback: next hop must be strictly closer to the target
    // than we are (forward progress). Loop protection is the caller's job: the hop limit for the
    // MS02b OH forwarding, the packet_id dedup for Flaschenpost v2 routing.
    KademliaId own = serverContext.getOwnNodeId();
    if (own == null) {
      return null; // no identity yet: nothing can be closer than we are
    }
    if (serverContext.isProtocol24()) {
      return kademliaStepV24(candidates, targetNodeId, own, boundedByHops, from);
    }
    Peer nearest = candidates.first();
    int ourDistance = targetNodeId.getDistance(own);
    int nearestDistance = targetNodeId.getDistance(nearest.getKademliaId());
    if (nearestDistance < ourDistance) {
      return nearest;
    }
    log.debug("no peer closer to {} than ourselves, dropping", targetNodeId);
    return null;
  }

  /**
   * The Kademlia step of protocol 24. Without a node graph it is the only way through another node.
   *
   * @param candidates sorted by their XOR distance to the target
   */
  private static Peer kademliaStepV24(
      TreeSet<Peer> candidates,
      KademliaId targetNodeId,
      KademliaId own,
      boolean boundedByHops,
      KademliaId from) {
    for (Peer p : candidates) {
      if (boundedByHops) {
        if (!p.getKademliaId().equals(from)) {
          return p;
        }
      } else if (distance(p.getKademliaId(), targetNodeId).compareTo(distance(own, targetNodeId))
          < 0) {
        return p;
      }
    }
    log.debug("no peer to forward toward {}, dropping", targetNodeId);
    return null;
  }

  private static BigInteger distance(KademliaId one, KademliaId other) {
    return one.getInt().xor(other.getInt());
  }
}
