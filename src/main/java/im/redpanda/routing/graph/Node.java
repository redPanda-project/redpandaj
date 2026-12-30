package im.redpanda.routing.graph;

import im.redpanda.core.ServerContext;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.NodeId;
import im.redpanda.identity.crypt.Utils;
import java.util.ArrayList;
import java.util.List;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * A node of the DHT/graph as this node knows it. Persisted as explicit JSON (see {@code NodeCodec})
 * — not {@code Serializable} since T117, so moving this class cannot make the node graph or the
 * node cache unreadable.
 */
public class Node {

  static final int MAX_SCORE_VALUE = 50;

  /**
   * Most connection points kept per node; a node has a few addresses (IPv4, IPv6, a changed one).
   */
  static final int MAX_CONNECTION_POINTS = 16;

  /** A connection point not seen for two weeks is dropped from the persisted node. */
  static final long CONNECTION_POINT_MAX_AGE_MS = 1000L * 60L * 60L * 24L * 14L;

  /** After this many failed attempts a confirmed point is no longer the preferred address. */
  private static final int FAILING_RETRIES = 3;

  /*
   * How much a connection point is trusted: announced by another peer, sighted on a connection with
   * this node, or confirmed by dialling it.
   */
  private static final int ANNOUNCED = 0;
  private static final int SIGHTED = 1;
  private static final int CONFIRMED = 2;

  private static final Logger logger = LogManager.getLogger();

  private final NodeId nodeId;
  private long lastSeen;
  // Guarded by "this": the outbound thread, the readers and the seen job all use it.
  private ArrayList<ConnectionPoint> connectionPoints;
  private int gmTestsSuccessful = 0;
  private int gmTestsFailed = 0;
  private long blacklistedSince = 0;

  /**
   * Creates a new Node and adds the Node to the NodeStore.
   *
   * @param nodeId
   */
  public Node(ServerContext serverContext, NodeId nodeId) {
    this.nodeId = nodeId;
    lastSeen = System.currentTimeMillis();
    // before the put: a save running at the same time sees a complete node
    connectionPoints = new ArrayList<>();
    serverContext.getNodeStore().put(nodeId.getKademliaId(), this);
    // run the get command afterwards to trigger the eviction timer
    serverContext.getNodeStore().get(nodeId.getKademliaId());
  }

  /**
   * Restores a persisted node (T117). Unlike {@code Node(ServerContext, NodeId)} this does
   * <b>not</b> touch a NodeStore: the caller is the storage layer, which is either filling the
   * graph of {@code LocalSettings} or the node cache itself.
   */
  Node(
      NodeId nodeId,
      long lastSeen,
      ArrayList<ConnectionPoint> connectionPoints,
      int gmTestsSuccessful,
      int gmTestsFailed,
      long blacklistedSince) {
    this.nodeId = nodeId;
    this.lastSeen = lastSeen;
    this.connectionPoints = connectionPoints;
    this.gmTestsSuccessful = gmTestsSuccessful;
    this.gmTestsFailed = gmTestsFailed;
    this.blacklistedSince = blacklistedSince;
  }

  public static void addNodeIfNotPresent(
      ServerContext serverContext, NodeId nodeId, String ip, int port) {
    Node byKademliaId = getByKademliaId(serverContext, nodeId.getKademliaId());
    if (byKademliaId == null) {
      Node node = new Node(serverContext, nodeId);
      if (ip != null) {
        node.addConnectionPoint(ip, port);
      }
    }
  }

  public NodeId getNodeId() {
    return nodeId;
  }

  public long getLastSeen() {
    return lastSeen;
  }

  public void seen() {
    this.lastSeen = System.currentTimeMillis();
  }

  /** The connection points currently known for this node, a copy of the list at this moment. */
  synchronized List<ConnectionPoint> getConnectionPoints() {
    List<ConnectionPoint> copy = new ArrayList<>(connectionPoints.size());
    for (ConnectionPoint point : connectionPoints) {
      copy.add(point);
    }
    return copy;
  }

  /**
   * The address to hand out for this node: a confirmed one, else one sighted on a connection, else
   * an announced one, among those the latest seen. A confirmed point that keeps failing stands
   * behind the sighted ones. {@code null} without any point.
   */
  public synchronized ConnectionPoint latestSeenConnectionPoint() {
    ConnectionPoint best = null;
    for (ConnectionPoint point : connectionPoints) {
      if (best == null
          || (handOutRank(point) == handOutRank(best)
              ? point.lastSeen > best.lastSeen
              : handOutRank(point) > handOutRank(best))) {
        best = point;
      }
    }
    return best;
  }

  private static int handOutRank(ConnectionPoint point) {
    if (point.confirmed && point.retries >= FAILING_RETRIES) {
      return 1;
    }
    // doubled, to leave room for the failing ones between announced and sighted
    return 2 * point.trust();
  }

  /**
   * Records that this node was seen at {@code ip:port} and evicts every connection point that has
   * not been seen for {@link #CONNECTION_POINT_MAX_AGE_MS}.
   *
   * <p>The loop used to {@code break} on the first match, so the staleness scan only ever covered
   * the entries before the match — and never ran at all for a long-lived stable connection, whose
   * point sits at the front of the list and is re-confirmed by {@code NodeConnectionPointsSeenJob}
   * every two minutes. The entries are persisted, so a node seen from many addresses over time
   * (mobile/NAT churn, replayed handshakes from many source IPs) accumulated connection points
   * without the intended 14-day bound.
   *
   * @param dialled we opened the connection to exactly this address. Only that confirms a point: of
   *     an incoming connection the ip is real, but the port is only what the other side announced.
   *     A point that is not dialled is a sighting and never pushes out a confirmed one.
   */
  public synchronized void seen(String ip, int port, boolean dialled) {
    seen();
    if (ip == null) {
      // T150: a connection point is an address we can dial again, so an entry without an ip is
      // not a weaker hint, it is no hint at all. It also used to be unpersistable: NodeCodec
      // wrote the ip as a JSON null and threw on reading one back, so a single such point made
      // the whole node cache unreadable and took the NodeStore down 15 minutes later (deploy
      // #9). The codec tolerates it now, but the point still carries no information.
      // Refreshing lastSeen is still right: we ARE talking to that node.
      return;
    }
    if (ip.length() > Utils.MAX_ADDRESS_LENGTH) {
      return; // no real address, see addConnectionPoint
    }
    ConnectionPoint connectionPoint = new ConnectionPoint(ip, port);

    ArrayList<ConnectionPoint> toRemove = new ArrayList<>();
    long staleBefore = this.lastSeen - CONNECTION_POINT_MAX_AGE_MS;

    boolean found = false;
    for (ConnectionPoint point : connectionPoints) {
      if (!found && point.equals(connectionPoint)) {
        point.setLastSeen(this.lastSeen);
        point.resetRetries();
        point.confirmed |= dialled;
        point.sighted |= !dialled;
        found = true;
        // just refreshed, so it can never be stale — and the scan must continue over the rest
        continue;
      }

      if (point.getLastSeen() < staleBefore) {
        logger.info("removed connection point since not seen since two weeks: " + point.getIp());
        toRemove.add(point);
      }
    }

    connectionPoints.removeAll(toRemove);

    // a dialled address always gets a slot
    if (!found && makeRoom(dialled ? CONFIRMED : SIGHTED)) {
      connectionPoint.confirmed = dialled;
      connectionPoint.sighted = !dialled;
      connectionPoints.add(connectionPoint);
    }

    for (ConnectionPoint point : connectionPoints) {
      logger.debug(
          "seen, ip list for node: %s:%s reties: %s, last seen: %s"
              .formatted(
                  point.getIp(),
                  point.getPort(),
                  point.getRetries(),
                  Utils.formatDurationFromNow(point.getLastSeen())));
    }
  }

  public static Node getByKademliaId(ServerContext serverContext, KademliaId id) {
    if (id == null) {
      return null;
    }
    return serverContext.getNodeStore().get(id);
  }

  /**
   * Removes points until one more fits. A list loaded from disk may be longer than the limit.
   *
   * @param trust of the new point; a point trusted more than that is never given up
   * @return false if there is no room because of that
   */
  private boolean makeRoom(int trust) {
    while (connectionPoints.size() >= MAX_CONNECTION_POINTS) {
      ConnectionPoint victim = leastValuable(trust);
      if (victim == null) {
        return false;
      }
      connectionPoints.remove(victim);
    }
    return true;
  }

  /**
   * The connection point to give up when the list is full: the least trusted first; among confirmed
   * ones the one with the most failed attempts; then the oldest.
   *
   * @param maxTrust return {@code null} if every point is trusted more than that
   */
  private ConnectionPoint leastValuable(int maxTrust) {
    ConnectionPoint worst = null;
    for (ConnectionPoint point : connectionPoints) {
      if (point.trust() > maxTrust) {
        continue;
      }
      if (worst == null || isLessValuable(point, worst)) {
        worst = point;
      }
    }
    return worst;
  }

  private static boolean isLessValuable(ConnectionPoint a, ConnectionPoint b) {
    if (a.trust() != b.trust()) {
      return a.trust() < b.trust();
    }
    if (a.confirmed && a.retries != b.retries) {
      return a.retries > b.retries;
    }
    return a.lastSeen < b.lastSeen;
  }

  /**
   * Adds an address that another peer told us about. It is only announced. When the list is full it
   * only replaces another announced address; sighted and confirmed ones are never pushed out by it.
   */
  public synchronized boolean addConnectionPoint(String ip, int port) {
    // Same invariant as in seen(String, int): no connection point without an ip ever enters a node,
    // so none can ever be written (T150). No real address is longer than the limit.
    if (ip == null || ip.length() > Utils.MAX_ADDRESS_LENGTH) {
      return false;
    }
    ConnectionPoint connectionPoint = new ConnectionPoint(ip, port);

    // todo can be removed later
    if (connectionPoints == null) {
      connectionPoints = new ArrayList<>();
    }

    if (connectionPoints.contains(connectionPoint)) {
      return false;
    }
    if (!makeRoom(ANNOUNCED)) {
      return false;
    }
    connectionPoints.add(connectionPoint);
    return true;
  }

  /** Takes one failed attempt back that was counted for this connection point. */
  public synchronized void takeBackRetry(String ip, int port) {
    ConnectionPoint connectionPoint = new ConnectionPoint(ip, port);
    for (ConnectionPoint point : connectionPoints) {
      if (point.equals(connectionPoint)) {
        point.takeBackRetry();
      }
    }
  }

  public synchronized int incrRetry(String ip, int port) {
    ConnectionPoint connectionPoint = new ConnectionPoint(ip, port);
    for (ConnectionPoint point : connectionPoints) {
      if (point.equals(connectionPoint)) {
        point.IncrRetries();
        return point.getRetries();
      }
    }
    return 0;
  }

  /**
   * The blacklist timestamp, for the storage layer only. A getter rather than a widened field, so
   * persistence does not enlarge the mutation surface of Node.
   */
  long blacklistedSince() {
    return blacklistedSince;
  }

  public void resetBlacklisted() {
    blacklistedSince = 0;
  }

  public static class ConnectionPoint {
    String ip;
    int port;
    volatile long lastSeen;
    volatile int retries;

    /** Whether we reached this node at this address ourselves. */
    volatile boolean confirmed;

    /**
     * Whether a connection with this node showed this address. Not persisted: {@code
     * NodeConnectionPointsSeenJob} sets it again for a connected node.
     */
    volatile boolean sighted;

    private int trust() {
      if (confirmed) {
        return CONFIRMED;
      }
      return sighted ? SIGHTED : ANNOUNCED;
    }

    public ConnectionPoint(String ip, int port) {
      this(ip, port, System.currentTimeMillis(), 0);
    }

    /** Restores a persisted connection point (T117); see the restoring Node constructor. */
    ConnectionPoint(String ip, int port, long lastSeen, int retries) {
      this.ip = ip;
      this.port = port;
      this.lastSeen = lastSeen;
      this.retries = retries;
    }

    public long getLastSeen() {
      return lastSeen;
    }

    public int getPort() {
      return port;
    }

    public String getIp() {
      return ip;
    }

    public int getRetries() {
      return retries;
    }

    public void setLastSeen(long lastSeen) {
      this.lastSeen = lastSeen;
    }

    public void IncrRetries() {
      retries++;
    }

    void takeBackRetry() {
      retries = Math.max(0, retries - 1);
    }

    public void resetRetries() {
      retries = 0;
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (o == null || getClass() != o.getClass()) {
        return false;
      }

      ConnectionPoint that = (ConnectionPoint) o;

      if (port != that.port) {
        return false;
      }
      return ip != null ? ip.equals(that.ip) : that.ip == null;
    }

    @Override
    public int hashCode() {
      int result = ip != null ? ip.hashCode() : 0;
      result = 31 * result + port;
      return result;
    }
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }

    Node node = (Node) o;

    return nodeId.equals(node.nodeId);
  }

  @Override
  public int hashCode() {
    return nodeId.hashCode();
  }

  public int getGmTestsSuccessful() {
    return gmTestsSuccessful;
  }

  public void setGmTestsSuccessful(int gmTestsSuccessful) {
    this.gmTestsSuccessful = gmTestsSuccessful;
  }

  public int getGmTestsFailed() {
    return gmTestsFailed;
  }

  public void setGmTestsFailed(int gmTestsFailed) {
    this.gmTestsFailed = gmTestsFailed;
  }

  public void increaseGmTestsFailed() {
    this.gmTestsFailed++;
  }

  public void increaseGmTestsSuccessful() {
    this.gmTestsSuccessful++;
  }

  public int getScore() {
    int score =
        Math.min(MAX_SCORE_VALUE, gmTestsSuccessful) * 3
            - Math.min(MAX_SCORE_VALUE, gmTestsFailed) * 5;

    if (System.currentTimeMillis() - lastSeen > 1000L * 60L * 60L) {
      score -= 20;
    }

    return score;
  }

  public void cleanChecks() {
    // todo: make threadsafe?
    if (getGmTestsFailed() > MAX_SCORE_VALUE) {
      setGmTestsFailed(MAX_SCORE_VALUE);
    }

    if (getGmTestsSuccessful() > MAX_SCORE_VALUE) {
      setGmTestsSuccessful(MAX_SCORE_VALUE);
      if (getGmTestsFailed() > 0) {
        gmTestsFailed--;
        setGmTestsSuccessful(MAX_SCORE_VALUE - 5);
      }
    }
  }

  @Override
  public String toString() {
    return nodeId.getKademliaId().toString();
  }

  public boolean isBlacklisted() {
    return blacklistedSince != 0
        && System.currentTimeMillis() - blacklistedSince < NodeStore.NODE_BLACKLISTED_FOR_GRAPH;
  }

  public void touchBlacklisted() {
    blacklistedSince = System.currentTimeMillis();
    setGmTestsSuccessful(0);
    setGmTestsFailed(0);
  }
}
