package im.redpanda.dht;

import im.redpanda.core.ServerContext;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.crypt.Base58;
import im.redpanda.identity.crypt.Sha256Hash;
import im.redpanda.ops.JobScheduler;
import im.redpanda.ops.Log;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.concurrent.locks.ReentrantLock;

public class KadStoreManager {

  /**
   * Total stored size ({@link StoredRecord#storedSize()}) above which the eviction sweep
   * additionally applies the shorter, distance-based {@code keepTime} (space pressure). Below this
   * threshold entries are kept for the full {@link #MAX_KEEP_TIME}: for a random id the XOR
   * distance to our node is almost always ~160, which would collapse the distance-based retention
   * to its 61-minute floor and effectively wipe small stores (the pre-L6 behavior, see PR #279). A
   * trailing {@code * 0} used to zero this threshold out by accident.
   *
   * <p>T67 retention decision: expiry at {@code MAX_KEEP_TIME} is enforced on every node regardless
   * of store size — by the periodic sweep in {@link #put(StoredRecord)} and lazily in {@link
   * #get(KademliaId)} — so a node never serves or re-spreads a record that {@code put()} would
   * reject as too old. Only the distance-based shortening stays gated on this size.
   */
  private static final int MIN_SIZE = 1024 * 1024 * 10;

  /**
   * Hard retention limit: 14 days. {@code put()} rejects anything older, the eviction sweep drops
   * entries past this age even below {@link #MIN_SIZE}, and {@code get()} never returns them.
   */
  private static final long MAX_KEEP_TIME = 1000L * 60L * 60L * 24L * 14L;

  /** A record may be dated this far ahead of the clock of this node. */
  private static final long MAX_AHEAD = 1000L * 60L * 15L;

  /** Store limits of protocol 24: so many signers at one location, so many record bytes in all. */
  static final int MAX_SIGNERS_PER_LOCATION = 8;

  static final int MAX_SIZE_V24 = 1024 * 1024 * 32;

  /** The time between the starts of two insert jobs of {@link #maintain()} on protocol 24. */
  private static final long MAINTAIN_SPACING_MS = 2;

  /**
   * Largest content of a record that is stored and passed on. The records of today are 1 KiB at
   * most (channel records) or a few KiB (node info); a larger one is dropped without any other
   * reaction.
   */
  public static final int MAX_RECORD_CONTENT_BYTES = 64 * 1024;

  /**
   * Hard limits of the store. Above one of them the expired entries go, then those farthest from
   * our id, until 90% of the limit is left, so that not every put has to walk the whole store.
   */
  private static final long MAX_STORE_BYTES = 64L * 1024 * 1024;

  private static final int MAX_ENTRIES = 50_000;

  /** Counted per entry on top of its arrays: objects and map node. */
  static final int ENTRY_OVERHEAD_BYTES = 256;

  /**
   * The DHT store of <b>this</b> node. Instance state since T118: {@code entries}, its {@code
   * lock}, the sweep timestamp and the byte counter used to be {@code static}, so two {@link
   * ServerContext}s in one JVM shared one custodian store — a scope leak, given that {@code
   * ServerContext} has owned a {@code KadStoreManager} per node since it was introduced.
   */
  private final Map<StoredRecord.Key, StoredRecord> entries = new HashMap<>();

  /** Records per location, protocol 24 only. */
  private final Map<KademliaId, Integer> signersAt = new HashMap<>();

  private final ReentrantLock lock = new ReentrantLock();
  private long lastCleanup = 0;
  private int size = 0;
  private long storedBytes = 0;
  private final long maxStoreBytes;
  private final int maxEntries;
  private final ServerContext serverContext;

  public KadStoreManager(ServerContext serverContext) {
    this(serverContext, MAX_STORE_BYTES, MAX_ENTRIES);
  }

  KadStoreManager(ServerContext serverContext, long maxStoreBytes, int maxEntries) {
    this.serverContext = serverContext;
    this.maxStoreBytes = maxStoreBytes;
    this.maxEntries = maxEntries;
  }

  /**
   * basic put operation into our DHT Storage, if entry exists with same KadId (on protocol 24: same
   * KadId and signer), only the one with the highest timestamp is kept; on protocol 24 only a
   * record of the same kind replaces it. If timestamp is too far in the future, the content is
   * ignored! So is a record of the protocol the node does not run, and on protocol 24 a record of a
   * new pair that is above a store limit.
   *
   * @param content
   * @return whether the record was accepted. A full store may drop it again right away if it is
   *     among the farthest from our id; the caller still passes it on.
   */
  public boolean put(StoredRecord content) {

    if (serverContext.isProtocol24() != (content.signerId() != null)) {
      Log.put("DHT record of the other protocol ignored", 50);
      return false;
    }
    // protocol 24 has its own limits, see DhtRecordLimits and hasRoomFor
    if (!serverContext.isProtocol24() && content.getContent().length > MAX_RECORD_CONTENT_BYTES) {
      Log.put("Content for DHT entry is too large!", 50);
      return false;
    }
    StoredRecord.Key key = content.key();

    long currTime = System.currentTimeMillis();

    if (content.getTimestamp() - currTime > MAX_AHEAD) {
      Log.put("Content for DHT entry is too new!", 50);
      return false;
    } else if (content.getTimestamp() < currTime - MAX_KEEP_TIME) {
      Log.put("Content for DHT entry is too old!", 50);
      return false;
    }

    boolean saved = false;

    lock.lock();
    try {
      StoredRecord foundContent = entries.get(key);

      if (foundContent == null
          ? hasRoomFor(content)
          : content.kind() == foundContent.kind()
              && content.getTimestamp() > foundContent.getTimestamp()) {
        entries.put(key, content);
        size += content.storedSize();
        storedBytes += cost(content);
        if (foundContent != null) {
          size -= foundContent.storedSize();
          storedBytes -= cost(foundContent);
        } else if (content.signerId() != null) {
          signersAt.merge(content.getId(), 1, Integer::sum);
        }
        saved = true;
      }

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
          Iterator<StoredRecord> iterator = entries.values().iterator();
          while (iterator.hasNext()) {
            StoredRecord c = iterator.next();

            int distance = own.getDistance(c.getId());

            long keepTime = (long) Math.ceil(1000L * 60L * 60L * 24L * (long) (160 - distance));

            keepTime =
                Math.max(keepTime, 1000L * 60L * 61L); // at least 61 mins such that the maintenance
            // routine can spread the entry
            keepTime = Math.min(keepTime, MAX_KEEP_TIME); // max time

            if (c.getTimestamp() < currTime - keepTime) {
              iterator.remove();
              forget(c);
            }
          }
        }
      }

      if (saved && !serverContext.isProtocol24()) {
        enforceLimits(currTime);
      }

    } finally {
      lock.unlock();
    }

    return saved;
  }

  /**
   * Returns the stored content of protocol 23 for the given id, or {@code null} if there is none or
   * it is older than {@link #MAX_KEEP_TIME}. Entries past that age are expired lazily here because
   * the eviction sweep only runs from {@link #put(StoredRecord)} — a node that receives no puts
   * must still never serve a record that {@code put()} would reject as too old (T67).
   */
  public KadContent get(KademliaId id) {
    return (KadContent) find(StoredRecord.Key.of(id, null));
  }

  /** Like {@link #get(KademliaId)} for the record of protocol 24 of this signer. */
  public StoredRecord get(KademliaId location, byte[] signerId) {
    return find(StoredRecord.Key.of(location, signerId));
  }

  /** Whether a record of this timestamp is neither too old nor too far ahead to be stored. */
  static boolean hasValidAge(long timestamp) {
    long now = System.currentTimeMillis();
    return timestamp - now <= MAX_AHEAD && timestamp >= now - MAX_KEEP_TIME;
  }

  /** Whether the pair of this record is held, in its kind, as new as the record or newer. */
  boolean holds(StoredRecord record) {
    StoredRecord held = find(record.key());
    return held != null
        && held.kind() == record.kind()
        && held.getTimestamp() >= record.getTimestamp();
  }

  private StoredRecord find(StoredRecord.Key key) {
    lock.lock();
    try {
      StoredRecord content = entries.get(key);
      if (content == null) {
        return null;
      }
      if (content.getTimestamp() < System.currentTimeMillis() - MAX_KEEP_TIME) {
        entries.remove(key);
        forget(content);
        return null;
      }
      return content;
    } finally {
      lock.unlock();
    }
  }

  /** Whether a record of a new pair may be added. Callers must hold {@link #lock}. */
  private boolean hasRoomFor(StoredRecord content) {
    return content.signerId() == null
        || signersAt.getOrDefault(content.getId(), 0) < MAX_SIGNERS_PER_LOCATION
            && size + content.storedSize() <= MAX_SIZE_V24;
  }

  /** The accounting for a removed entry. Callers must hold {@link #lock}. */
  private void forget(StoredRecord content) {
    size -= content.storedSize();
    storedBytes -= cost(content);
    if (content.signerId() != null) {
      signersAt.computeIfPresent(content.getId(), (id, count) -> count > 1 ? count - 1 : null);
    }
  }

  public void printStatus() {
    lock.lock();
    int totalBytes = 0;
    try {
      for (StoredRecord record : entries.values()) {

        Duration duration = Duration.ofMillis(System.currentTimeMillis() - record.getTimestamp());
        ByteBuffer hashed = ByteBuffer.allocate(8 + record.getContent().length);
        hashed.putLong(record.getTimestamp()).put(record.getContent());
        System.out.println(
            "id: "
                + record.getId().toString()
                + " "
                + formatDuration(duration)
                + " "
                + Base58.encode(Sha256Hash.create(hashed.array()).getBytes()));
        totalBytes += record.getContent().length;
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
      for (StoredRecord kc : entries.values()) {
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

  /** Callers must hold {@link #lock}. */
  private void enforceLimits(long currTime) {
    boolean tooManyBytes = storedBytes > maxStoreBytes;
    boolean tooManyEntries = entries.size() > maxEntries;
    if (!tooManyBytes && !tooManyEntries) {
      return;
    }
    expireEntriesOlderThan(currTime - MAX_KEEP_TIME);

    long bytesLeft = tooManyBytes ? maxStoreBytes / 10 * 9 : maxStoreBytes;
    int entriesLeft = tooManyEntries ? maxEntries / 10 * 9 : maxEntries;
    if (storedBytes <= bytesLeft && entries.size() <= entriesLeft) {
      return;
    }

    KademliaId ownId = serverContext.getOwnNodeId();
    if (ownId == null) {
      return;
    }
    record Stored(StoredRecord.Key key, byte[] distance) {}
    ArrayList<Stored> farthestFirst = new ArrayList<>(entries.size());
    for (StoredRecord.Key key : entries.keySet()) {
      farthestFirst.add(new Stored(key, ownId.xor(key.location()).getBytes()));
    }
    farthestFirst.sort((a, b) -> Arrays.compareUnsigned(b.distance(), a.distance()));
    for (Stored stored : farthestFirst) {
      if (storedBytes <= bytesLeft && entries.size() <= entriesLeft) {
        break;
      }
      forget(entries.remove(stored.key()));
    }
  }

  private static long cost(StoredRecord content) {
    int length =
        content instanceof KadContent kadContent ? kadContent.storedLength() : content.storedSize();
    return length + (long) ENTRY_OVERHEAD_BYTES;
  }

  /**
   * Removes all entries with a timestamp older than the given cutoff and updates the counters.
   * Callers must hold {@link #lock}.
   */
  private void expireEntriesOlderThan(long cutoff) {
    Iterator<StoredRecord> iterator = entries.values().iterator();
    while (iterator.hasNext()) {
      StoredRecord c = iterator.next();
      if (c.getTimestamp() < cutoff) {
        iterator.remove();
        forget(c);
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
