package im.redpanda.dht;

import static com.google.protobuf.ByteString.copyFrom;

import im.redpanda.core.Command;
import im.redpanda.core.ServerContext;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.crypt.Sha256Hash;
import im.redpanda.ops.Job;
import im.redpanda.proto.KademliaGet;
import im.redpanda.proto.KademliaIdProto;
import im.redpanda.transport.Peer;
import im.redpanda.transport.PeerList;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Optional;
import java.util.concurrent.ConcurrentNavigableMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

public class KademliaSearchJob extends Job {

  private static final Logger logger = LogManager.getLogger();

  /**
   * Here we use a blacklist to block search request for the same KademliaId in short time
   * intervals. If a search is initialized from a node and the next nodes also have to start a
   * search request, it is possible that two nodes request the same search from us. This blacklist
   * will block any duplicated request for the same search.
   */
  private static final HashMap<KademliaId, Long> kademliaIdSearchBlacklist =
      new HashMap<KademliaId, Long>();

  private static final ReentrantLock kademliaIdSearchBlacklistLock = new ReentrantLock();

  /**
   * How long a KademliaId stays blacklisted. Expired entries are evicted by {@link
   * KademliaSearchJobHousekeeper}, which is started in {@code App}.
   */
  static final long BLACKLIST_KEY_FOR = 1000L * 30L;

  public static final int SEND_TO_NODES = 2;
  private static final int NONE = 0;
  private static final int ASKED = 2;
  private static final int SUCCESS = 1;

  private final KademliaId id;

  /** The signer of the searched record on protocol 24, {@code null} on protocol 23. */
  private final byte[] signerId;

  /** The newest answer for exactly this pair, protocol 24. Guarded by {@link #contents}. */
  private StoredRecord found;

  // ConcurrentSkipListMap: ack() is called from network threads while work()
  // iterates this map on a job thread (Sentry REDPANDAJ-2E9)
  private ConcurrentNavigableMap<Peer, Integer> peers = null;
  private final ArrayList<KadContent> contents = new ArrayList<>();

  public KademliaSearchJob(ServerContext serverContext, KademliaId id) {
    this(serverContext, id, null);
  }

  /** On protocol 24 a search names the location and the signer id of the record. */
  public KademliaSearchJob(ServerContext serverContext, KademliaId id, byte[] signerId) {
    super(serverContext);
    this.id = id;
    this.signerId = signerId == null ? null : signerId.clone();
  }

  @Override
  public void init() {

    if (serverContext.isProtocol24() != (signerId != null)) {
      logger.debug("a search for {} without the signer of this protocol, not started", id);
      fail();
      done();
      return;
    }

    /*
     * Check whether this KademliaId was searched recently, so that no search loops occur. After a
     * search the key stays blacklisted for BLACKLIST_KEY_FOR; while it is, only direct searches are
     * answered for that key. TODO: maybe we should keep a list of "requesters" per search so that
     * we can send an answer to all of them.
     */
    long currentTimeMillis = System.currentTimeMillis();
    KademliaId pauseKey = pauseKey();

    kademliaIdSearchBlacklistLock.lock();
    try {
      Long blacklistedTill = kademliaIdSearchBlacklist.get(pauseKey);
      if (blacklistedTill == null || currentTimeMillis - blacklistedTill >= 0) {
        kademliaIdSearchBlacklist.put(pauseKey, currentTimeMillis + BLACKLIST_KEY_FOR);
      } else if (!rejectsBlacklistedKey()) {
        // locally originated lookup (see rejectsBlacklistedKey): runs anyway, the entry stays
        // so peer-triggered searches for this key keep being cut off
        logger.debug("{} for blacklisted key {} runs anyway", getClass().getSimpleName(), id);
      } else {
        // todo: maybe we should inform the peer that he should retry a KadSearch in
        // some seconds?
        fail();
        done();
        return;
      }
    } finally {
      kademliaIdSearchBlacklistLock.unlock();
    }

    // key is not blacklisted, lets sort the peers by the destination key
    peers = new ConcurrentSkipListMap<>(new PeerComparator(id));

    PeerList peerList = serverContext.getPeerList();

    // insert all nodes
    for (Peer p : peerList.snapshot()) {

      // do not add the peer if the peer is not connected or the nodeId is unknown!
      if (p.getNodeId() == null || !p.isConnected()) {
        continue;
      }

      // do not ask light clients for kad entries...
      if (p.isLightClient()) {
        continue;
      }

      if (serverContext.isProtocol24() && !p.isAttachedNodeV24()) {
        continue;
      }

      peers.put(p, NONE);
    }
  }

  @Override
  public void work() {
    // init() returns early (blacklisted id: fail() + done(), see above) before peers is
    // set. done() cancels the recurring future, but a concurrently already-dispatched
    // run() can still reach work() in that same window (Sentry REDPANDAJ-2E3) — bail out
    // instead of NPEing on peers.keySet().
    if (peers == null) {
      return;
    }

    /** check for timeout, maybe we already got an answer but not SEND_TO_NODES */
    if (getEstimatedRuntime() > 1000 * 5) {
      logger.debug("5 second timeout reached for KadSearch");
      success();
      done();
      return;
    }

    int askedPeers = 0;
    int successfullPeers = 0;
    for (Peer p : peers.keySet()) {

      Integer status = peers.get(p);
      if (status == SUCCESS) {
        successfullPeers++;
        askedPeers++;
        continue;
      } else if (status == ASKED) {
        continue;
      }

      if (successfullPeers >= SEND_TO_NODES) {
        break;
      }

      if (askedPeers >= SEND_TO_NODES) {
        // the check for done will be made below the loop
        break;
      }

      if (p.isConnected() && p.isIntegrated()) {

        var builder =
            KademliaGet.newBuilder()
                .setJobId(getJobId())
                .setSearchedId(
                    KademliaIdProto.newBuilder().setKeyBytes(copyFrom(id.getBytes())).build());
        if (signerId != null) {
          builder.setSignerId(copyFrom(signerId));
        }
        var getMsg = builder.build();

        try {
          // lets not wait too long for a lock, since this job may timeout otherwise — a peer
          // whose write buffer stays busy (or that disconnected) is simply not counted as asked.
          if (p.tryEnqueueFrame(
              Command.KADEMLIA_GET, getMsg.toByteArray(), 50, TimeUnit.MILLISECONDS)) {
            peers.put(p, ASKED);
            askedPeers++;
          }
        } catch (InterruptedException e) {
          // Restore the flag: swallowing it left the job's thread looking uninterrupted.
          Thread.currentThread().interrupt();
          logger.debug("interrupted while queueing KADEMLIA_GET for {}", p);
        }
      }
    }

    /**
     * Lets check if already SEND_TO_NODES peers answered and check if all peers list answered, the
     * peers list may be small if we are near the search key...
     */
    if (successfullPeers >= SEND_TO_NODES || successfullPeers == peers.size()) {
      success();
      done();
    }
  }

  protected void fail() {}

  /** What the pause between searches counts by: the pair of location and signer. */
  private KademliaId pauseKey() {
    return pairKey(id, signerId);
  }

  /** One id for a location and a signer id; the location itself without a signer. */
  static KademliaId pairKey(KademliaId location, byte[] signerId) {
    if (signerId == null) {
      return location;
    }
    ByteBuffer pair = ByteBuffer.allocate(KademliaId.ID_LENGTH_BYTES + signerId.length);
    pair.put(location.getBytes()).put(signerId);
    return KademliaId.fromFirstBytes(Sha256Hash.create(pair.array()).getBytes());
  }

  /** The newest record of the searched pair that was answered, protocol 24. */
  protected Optional<StoredRecord> found() {
    synchronized (contents) {
      return Optional.ofNullable(found);
    }
  }

  /**
   * Whether a search for a key that is still on the anti-loop blacklist fails right away. The
   * blacklist exists for searches that peers trigger on our behalf (a {@code KADEMLIA_GET} we
   * cannot answer locally starts {@link KademliaSearchJobAnswerPeer}): two nodes asking each other
   * for the same missing key must not ping-pong. A lookup this node needs for its own work (T162:
   * {@code OhResolveJob} for every forwarded deposit) is not part of such a loop — failing it only
   * because an earlier lookup or a peer's search touched the same key in the last 30 s drops the
   * deposit. Such subclasses return {@code false}; they still blacklist the key.
   */
  protected boolean rejectsBlacklistedKey() {
    return true;
  }

  protected ArrayList<KadContent> success() {

    synchronized (contents) {
      if (contents.isEmpty()) {
        return null;
      }

      // lets get the newest one!
      contents.sort(
          (o1, o2) ->
              o1.getTimestamp() < o2.getTimestamp()
                  ? -1
                  : o1.getTimestamp() > o2.getTimestamp() ? 1 : 0);

      return contents;
    }
  }

  public void ack(KadContent c, Peer p) {
    synchronized (contents) {
      contents.add(c);
    }
    countAnswer(p);
  }

  /** Whether this is a record of the searched pair, protocol 24. */
  boolean searches(StoredRecord record) {
    return signerId != null && record.key().equals(StoredRecord.Key.of(id, signerId));
  }

  /** An answer of protocol 24; one for another pair than the searched is ignored. */
  public void answeredWith(StoredRecord record, Peer p) {
    if (!searches(record)) {
      logger.debug("job {}: {} answered with another record than the searched", getJobId(), p);
      return;
    }
    synchronized (contents) {
      if (found == null || record.getTimestamp() > found.getTimestamp()) {
        found = record;
      }
    }
    countAnswer(p);
  }

  private void countAnswer(Peer p) {
    // Same two holes the insert job had, reachable from KADEMLIA_GET_ANSWER: peers is null until
    // init() has run (Job.start() registers the job first) and on the blacklisted-key path above,
    // and the map's PeerComparator dereferences getKademliaId(), which is null for a peer that
    // never sent a public key. The answer itself is kept either way — only the bookkeeping of
    // which peer we asked is skipped, and such a peer was never in the map to begin with.
    if (peers == null || p.getNodeId() == null) {
      logger.debug("not counting the KADEMLIA_GET_ANSWER of {} towards job {}", p, getJobId());
      return;
    }
    peers.put(p, SUCCESS);
  }

  public static HashMap<KademliaId, Long> getKademliaIdSearchBlacklist() {
    return kademliaIdSearchBlacklist;
  }

  public static ReentrantLock getKademliaIdSearchBlacklistLock() {
    return kademliaIdSearchBlacklistLock;
  }
}
