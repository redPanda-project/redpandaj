package im.redpanda.dht;

import im.redpanda.core.ServerContext;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.crypt.Base58;
import im.redpanda.ops.JobScheduler;
import im.redpanda.ops.Log;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.concurrent.locks.ReentrantLock;

public class KadStoreManager {

  /**
   * Total stored content size (without keys) above which the eviction sweep additionally applies
   * the shorter, distance-based {@code keepTime} (space pressure). Below this threshold entries are
   * kept for the full {@link #MAX_KEEP_TIME}: for a random id the XOR distance to our node is
   * almost always ~160, which would collapse the distance-based retention to its 61-minute floor
   * and effectively wipe small stores (the pre-L6 behavior, see PR #279). A trailing {@code * 0}
   * used to zero this threshold out by accident.
   *
   * <p>T67 retention decision: expiry at {@code MAX_KEEP_TIME} is enforced on every node regardless
   * of store size — by the periodic sweep in {@link #put(KadContent)} and lazily in {@link
   * #get(KademliaId)} — so a node never serves or re-spreads a record that {@code put()} would
   * reject as too old. Only the distance-based shortening stays gated on this size.
   */
  private static final int MIN_SIZE = 1024 * 1024 * 10;

  /**
   * Hard retention limit: 14 days. {@code put()} rejects anything older, the eviction sweep drops
   * entries past this age even below {@link #MIN_SIZE}, and {@code get()} never returns them.
   */
  private static final long MAX_KEEP_TIME = 1000L * 60L * 60L * 24L * 14L;

  /** The time between the starts of two insert jobs of {@link #maintain()} on protocol 24. */
  private static final long MAINTAIN_SPACING_MS = 2;

  /**
   * The DHT store of <b>this</b> node. Instance state since T118: {@code entries}, its {@code
   * lock}, the sweep timestamp and the byte counter used to be {@code static}, so two {@link
   * ServerContext}s in one JVM shared one custodian store — a scope leak, given that {@code
   * ServerContext} has owned a {@code KadStoreManager} per node since it was introduced.
   */
  private final Map<KademliaId, KadContent> entries = new HashMap<>();

  private final ReentrantLock lock = new ReentrantLock();
  private long lastCleanup = 0;
  private int size = 0;
  private final ServerContext serverContext;

  public KadStoreManager(ServerContext serverContext) {
    this.serverContext = serverContext;
  }

  /**
   * basic put operation into our DHT Storage, if entry exists with same KadId, only the one with
   * the highest timestamp is kept. If timestamp is too far in the future, the content is ignored!
   *
   * @param content
   */
  public boolean put(KadContent content) {

    KademliaId id = content.getId();

    long currTime = System.currentTimeMillis();

    if (content.getTimestamp() - currTime > 1000L * 60L * 15L) {
      Log.put("Content for DHT entry is too new!", 50);
      return false;
    } else if (content.getTimestamp() < currTime - MAX_KEEP_TIME) {
      Log.put("Content for DHT entry is too old!", 50);
      return false;
    }

    boolean saved = false;

    lock.lock();
    try {
      KadContent foundContent = entries.get(id);

      if (foundContent == null || content.getTimestamp() > foundContent.getTimestamp()) {
        entries.put(id, content);
        size += content.getContent().length;
        if (foundContent != null) {
          size -= foundContent.getContent().length;
        }
        saved = true;
      }

      // todo max size!
      // The sweep runs regardless of store size (throttled to ~10 s) so entries older than
      // MAX_KEEP_TIME are evicted on every node, matching the put() age gate above (T67). The
      // shorter distance-based keepTime only kicks in under space pressure (> MIN_SIZE),
      // measured after the hard expiry pass so stale bulk cannot trigger it.
      if (currTime > lastCleanup + 1000L * 10L * 1L) {
        lastCleanup = currTime;

        // pass 1: hard expiry at MAX_KEEP_TIME, independent of store size
        expireEntriesOlderThan(currTime - MAX_KEEP_TIME);

        // pass 2: distance-based shortening, only if the post-expiry store is still above
        // MIN_SIZE
        // without an own id, as before the identity is loaded, only the hard expiry applies
        KademliaId own = serverContext.getOwnNodeId();
        if (size > MIN_SIZE && own != null) {
          ArrayList<KademliaId> kademliaIds = new ArrayList<>();

          for (KadContent c : entries.values()) {

            int distance = own.getDistance(c.getId());

            long keepTime = (long) Math.ceil(1000L * 60L * 60L * 24L * (long) (160 - distance));

            keepTime =
                Math.max(keepTime, 1000L * 60L * 61L); // at least 61 mins such that the maintenance
            // routine can spread the entry
            keepTime = Math.min(keepTime, MAX_KEEP_TIME); // max time

            if (c.getTimestamp() < currTime - keepTime) {
              kademliaIds.add(c.getId());
              // entries.remove(c.getId());
              size -= c.getContent().length;
            }
          }

          for (KademliaId kadId : kademliaIds) {
            entries.remove(kadId);
          }
        }
      }

    } finally {
      lock.unlock();
    }

    return saved;
  }

  /**
   * Returns the stored content for the given id, or {@code null} if there is none or it is older
   * than {@link #MAX_KEEP_TIME}. Entries past that age are expired lazily here because the eviction
   * sweep only runs from {@link #put(KadContent)} — a node that receives no puts must still never
   * serve a record that {@code put()} would reject as too old (T67).
   */
  public KadContent get(KademliaId id) {
    lock.lock();
    try {
      KadContent content = entries.get(id);
      if (content == null) {
        return null;
      }
      if (content.getTimestamp() < System.currentTimeMillis() - MAX_KEEP_TIME) {
        entries.remove(id);
        size -= content.getContent().length;
        return null;
      }
      return content;
    } finally {
      lock.unlock();
    }
  }

  public void printStatus() {
    lock.lock();
    int totalBytes = 0;
    try {
      for (KademliaId id : entries.keySet()) {

        Duration duration =
            Duration.ofMillis(System.currentTimeMillis() - entries.get(id).getTimestamp());
        System.out.println(
            "id: "
                + id.toString()
                + " "
                + formatDuration(duration)
                + " "
                + Base58.encode(entries.get(id).createHash().getBytes()));
        totalBytes += entries.get(id).getContent().length;
      }
    } finally {
      lock.unlock();
    }
    System.out.println("size in kb: " + totalBytes / 1024.);
  }

  public void maintain() {
    lock.lock();
    try {
      // expire instead of re-spreading entries every other node's put() would reject as too
      // old (T67) — maintain() may be the only caller on a node that receives no puts
      expireEntriesOlderThan(System.currentTimeMillis() - MAX_KEEP_TIME);
      long delay = 0;
      for (KadContent kc : entries.values()) {
        KademliaInsertJob job = new KademliaInsertJob(serverContext, kc);
        if (serverContext.isProtocol24()) {
          // one after the other: the jobs all write to the same few nodes
          JobScheduler.runLater(job::start, delay);
          delay += MAINTAIN_SPACING_MS;
        } else {
          job.start();
        }
      }
    } finally {
      lock.unlock();
    }
  }

  /**
   * Removes all entries with a timestamp older than the given cutoff and updates {@link #size}.
   * Callers must hold {@link #lock}.
   */
  private void expireEntriesOlderThan(long cutoff) {
    Iterator<KadContent> iterator = entries.values().iterator();
    while (iterator.hasNext()) {
      KadContent c = iterator.next();
      if (c.getTimestamp() < cutoff) {
        size -= c.getContent().length;
        iterator.remove();
      }
    }
  }

  public static String formatDuration(Duration duration) {
    long seconds = duration.getSeconds();
    long absSeconds = Math.abs(seconds);
    String positive =
        "%d:%02d:%02d".formatted(absSeconds / 3600, absSeconds % 3600 / 60, absSeconds % 60);
    return seconds < 0 ? "-" + positive : positive;
  }
}
