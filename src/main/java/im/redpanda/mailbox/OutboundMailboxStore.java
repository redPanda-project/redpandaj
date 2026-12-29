package im.redpanda.mailbox;

import com.google.protobuf.InvalidProtocolBufferException;
import im.redpanda.outbound.v1.MailItem;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiConsumer;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Mailbox facade of the mailbox context: the stored items of every locally hosted OH.
 *
 * <p>T109: this class no longer owns a database. It is one of the two facades over the single
 * {@link OutboundStore} database; every write runs inside the owner's transaction, so an item write
 * and the matching handle write of the same operation commit together (or not at all).
 */
public class OutboundMailboxStore {

  private static final Logger logger = LoggerFactory.getLogger(OutboundMailboxStore.class);

  private final OutboundStore owner;

  /**
   * The persisted items: key = {@link OhId#toHex()} + ":" + zero-padded-19-digit-seqId, value =
   * MailItem.toByteArray(). BTreeMap gives lexicographic sort enabling efficient prefix range
   * queries per OH. Written by the writer of the store only, and read without the store lock.
   */
  private final NavigableMap<String, byte[]> mailboxItems;

  /**
   * Persisted per mailbox: ohId_hex → a sequence id reserved up to which numbers may have been
   * assigned (T40), up to {@link #RESERVED_NUMBERS} above the last one used. It keeps the sequence
   * climbing across a node restart even after all items of a mailbox have been acked and deleted.
   * Without it the counter would restart at 1 and any light client holding a higher persisted
   * cursor would never see later deposits.
   */
  private final Map<String, Long> seqCountersPersisted;

  /**
   * Mailboxes whose persisted sequence id cannot be read; it is left in the file. Also read by the
   * writer thread.
   */
  private final Set<String> unreadableCounters = ConcurrentHashMap.newKeySet();

  /** One mailbox as it is in memory. Guarded by the store lock. */
  private static final class Box {
    /** The last assigned sequence id. */
    long lastSeq;

    /** Up to this sequence id the items are handed out: committed, or within the reservation. */
    long visibleSeq;

    /** The reservation as it is committed. */
    long reserved;

    /** The reservation as last handed to the writer. */
    long planned;

    int count;
    long bytes;

    /** All items if {@code complete}; otherwise at least those not yet committed. */
    final TreeMap<Long, byte[]> items = new TreeMap<>();

    boolean complete = true;

    /** Bytes of {@code items}. */
    long held;

    /** The mailbox was removed with its handle; another one may have its place. */
    boolean dropped;

    /** For the one that took the place of a removed mailbox, while that is not committed. */
    Box removed;

    /** The same mailbox as loaded again from the file, after a failed commit. */
    Box rebuilt;

    /** Changes not yet committed. While there are any, the file is behind. */
    int unwritten;

    /**
     * While the file is being read for this mailbox: the callers waiting for that read, else {@code
     * null}. A mailbox with a read under way is not evicted.
     */
    List<Consumer<Throwable>> waiting;
  }

  /** The result of a fetch whose mailbox was removed while it waited; compared by identity. */
  static final List<MailItem> REMOVED = Collections.unmodifiableList(new ArrayList<>());

  /** The result of a fetch nobody waits for any more; compared by identity. */
  static final List<MailItem> ABANDONED = Collections.unmodifiableList(new ArrayList<>());

  /** Every mailbox that has items or an assigned sequence id. */
  private final Map<String, Box> boxes = new HashMap<>();

  /** The mailboxes holding items in memory, the least recently used one first. */
  private final LinkedHashMap<Box, Boolean> cached = new LinkedHashMap<>(16, 0.75f, true);

  private long cachedBytes;

  /** Reads of the file that are running or waiting for their turn. */
  private int loads;

  private final Object loadsDone = new Object();

  private static final int MAX_PARALLEL_READS = 2;

  private final Semaphore readPlaces = new Semaphore(MAX_PARALLEL_READS, true);

  /** Run before each lock section that serves a waiting caller, for tests. */
  volatile Runnable betweenWaiters = () -> {};

  /** Run before a mailbox is read from the file; a test holds the read up here. */
  volatile Consumer<String> beforeRead = ohKey -> {};

  /**
   * Transient overflow flags: ohId_hex of OHs that had deposits rejected (mailbox full or byte
   * quota reached) since the last fetch. Cleared by checkAndClearOverflow().
   *
   * <p>MS02b note: before MS02b this flag meant "oldest items were evicted (FIFO)". With reject-new
   * eviction nothing stored is ever displaced; the flag now signals "deposits were rejected", so
   * the client still learns that messages may be missing.
   *
   * <p>Deliberately not a projection of the stored state: it describes what happened since the last
   * fetch, so it is neither persisted nor restored by {@link #reload()} — including after a failed
   * commit, where a flag cleared by the failed transaction stays cleared (the client loses one
   * "deposits were rejected" hint, nothing that is stored). For the same reason {@link
   * #checkAndClearOverflow(OhId)} does not take the store lock: the set is thread-safe on its own
   * and is not part of the transactional state.
   */
  private final Set<String> overflowFlags = ConcurrentHashMap.newKeySet();

  static final int MAX_ITEMS_PER_MAILBOX = 500;

  /**
   * Per-item limit on the serialized {@link MailItem} size. Deposits above this are rejected
   * (BAD_REQUEST): the 500-item cap alone counts items, not bytes, so a single item could otherwise
   * be arbitrarily large.
   */
  public static final int MAX_ITEM_BYTES = 64 * 1024;

  /**
   * Byte quota per mailbox, independent of the item count. Deposits that would exceed it are
   * rejected (QUOTA_EXCEEDED).
   */
  static final long MAX_MAILBOX_BYTES = 4L * 1024 * 1024;

  /** Result of {@link #addMessage}: deposited, or rejected with the reason (MS02b hardening). */
  public enum AddResult {
    ADDED,
    REJECTED_ITEM_TOO_LARGE,
    REJECTED_MAILBOX_FULL,
    REJECTED_BYTE_QUOTA,
    /** Too much is waiting to be written, or the store is closing. */
    REJECTED_BUSY
  }

  private static final String SEQ_FMT = "%019d";

  /** A new reservation is written once fewer than half of these are left. */
  static final int RESERVED_NUMBERS = 1000;

  OutboundMailboxStore(
      OutboundStore owner,
      NavigableMap<String, byte[]> mailboxItems,
      Map<String, Long> seqCountersPersisted) {
    this.owner = owner;
    this.mailboxItems = mailboxItems;
    this.seqCountersPersisted = seqCountersPersisted;
    reload();
  }

  /**
   * Reads the counters of all mailboxes from the file, on open and after a failed commit; the items
   * follow when a mailbox is used.
   *
   * <p>The sequence counter has two inputs: {@code max(persistedReservation, maxSurvivingItemSeq)}
   * (T40). A fully-acked mailbox has no surviving items, so only the persisted value keeps the
   * sequence from restarting at 1 after a restart. Numbering goes on above the whole reservation,
   * as any number in it may have been handed out.
   *
   * <p>If that value cannot be read, the numbers go on from the current time in milliseconds (or
   * from the highest item, if that is higher): above everything assigned before, and rising from
   * one restart to the next (as long as the clock is not set back), so that no client cursor is
   * ahead of new items. Such a value often cannot be replaced either.
   */
  void reload() {
    Map<String, Box> loaded = new HashMap<>();
    for (Map.Entry<String, byte[]> entry : mailboxItems.entrySet()) {
      String key = entry.getKey();
      int sep = key.lastIndexOf(':');
      if (sep > 0) {
        Box box = loaded.computeIfAbsent(key.substring(0, sep), k -> new Box());
        box.lastSeq = Math.max(box.lastSeq, sequenceOf(key));
        box.count++;
        box.bytes += entry.getValue().length;
        box.complete = false;
      }
    }
    unreadableCounters.clear();
    long now = System.currentTimeMillis();
    for (String key : seqCountersPersisted.keySet()) {
      Long lastSeq;
      try {
        lastSeq = seqCountersPersisted.get(key);
      } catch (Throwable t) {
        lastSeq = null;
      }
      // also null for a key that the walk found
      if (lastSeq == null) {
        unreadableCounters.add(key);
        lastSeq = now;
      }
      Box box = loaded.computeIfAbsent(key, k -> new Box());
      box.lastSeq = Math.max(box.lastSeq, lastSeq);
      if (!unreadableCounters.contains(key)) {
        box.reserved = lastSeq;
        box.planned = lastSeq;
      }
    }
    loaded.values().forEach(box -> box.visibleSeq = box.lastSeq);
    boxes.forEach((key, box) -> replace(box, loaded.get(key)));
    boxes.clear();
    boxes.putAll(loaded);
    cached.clear();
    cachedBytes = 0;
  }

  /**
   * Those who wait hold the box of their request: tells them which one it is now. A removal that
   * was not committed is taken back, so it is the removed one that the file holds again.
   */
  private static void replace(Box box, Box loaded) {
    Box stored = box;
    while (stored.removed != null) {
      stored = stored.removed;
    }
    stored.dropped = loaded == null;
    stored.rebuilt = loaded;
    if (stored != box) {
      box.dropped = true;
    }
  }

  /** Whether the mailbox that was there is gone, also if it was loaded again since. */
  private static boolean removed(Box meant) {
    Box box = meant;
    while (box.rebuilt != null) {
      box = box.rebuilt;
    }
    return box.dropped;
  }

  /** Reports the sequence ids that cannot be read, once after opening. */
  void reportUnreadable() {
    if (!unreadableCounters.isEmpty()) {
      logger.error("{} sequence counter(s) cannot be read", unreadableCounters.size());
    }
  }

  /**
   * Writes a sequence id, or removes it for {@code null}. MapDB reads the old value first, which
   * fails for one that cannot be read: that must not fail the whole batch. Once it is replaced, a
   * failure is a real one; if the commit fails, {@link #reload()} finds it unreadable again.
   *
   * @return whether it was written
   */
  private boolean writeCounter(String ohKey, Long seqId) {
    try {
      if (seqId == null) {
        seqCountersPersisted.remove(ohKey);
      } else {
        seqCountersPersisted.put(ohKey, seqId);
      }
      unreadableCounters.remove(ohKey);
      return true;
    } catch (Throwable e) {
      if (!unreadableCounters.contains(ohKey)) {
        throw e;
      }
      // every deposit into this mailbox comes here, so without the trace
      logger.error("Could not replace an unreadable sequence counter: {}", e.toString());
      return false;
    }
  }

  private static String itemKey(String ohKey, long seqId) {
    return ohKey + ":" + String.format(SEQ_FMT, seqId);
  }

  private static long sequenceOf(String itemKey) {
    return Long.parseLong(itemKey.substring(itemKey.lastIndexOf(':') + 1));
  }

  private static String ohPrefix(String ohKey) {
    return ohKey + ":";
  }

  /**
   * Upper exclusive bound for all keys of ohKey. ";" (ASCII 59) > ":" (ASCII 58) and hex chars are
   * 0-9 and a-f, so this correctly bounds the range.
   */
  private static String ohCeiling(String ohKey) {
    return ohKey + ";";
  }

  /**
   * Adds a message to the mailbox for the given OH. Assigns a monotonically increasing sequence_id.
   *
   * <p>MS02b deposit hardening — reject-new instead of drop-oldest: a deposit into a full mailbox
   * (item cap or byte quota) is rejected and the overflow flag is set, but already-stored items are
   * never displaced. Spam can block a full mailbox, but cannot silently flush real messages.
   *
   * @return {@link AddResult#ADDED} or the rejection reason
   */
  public AddResult addMessage(OhId ohId, MailItem item) {
    String ohKey = ohId.toHex();
    return owner.tx(
        () -> {
          Box box = boxes.get(ohKey);
          long seqId = box == null ? 1L : box.lastSeq + 1;
          byte[] serialized = item.toBuilder().setSequenceId(seqId).build().toByteArray();

          if (serialized.length > MAX_ITEM_BYTES) {
            return AddResult.REJECTED_ITEM_TOO_LARGE;
          }
          if (box != null && box.count >= MAX_ITEMS_PER_MAILBOX) {
            overflowFlags.add(ohKey);
            return AddResult.REJECTED_MAILBOX_FULL;
          }
          if ((box == null ? 0 : box.bytes) + serialized.length > MAX_MAILBOX_BYTES) {
            overflowFlags.add(ohKey);
            return AddResult.REJECTED_BYTE_QUOTA;
          }
          if (owner.refusesWrites()) {
            overflowFlags.add(ohKey);
            return AddResult.REJECTED_BUSY;
          }
          add(ohKey, seqId, serialized);
          return AddResult.ADDED;
        });
  }

  /**
   * Stores a new item. It is handed out at once if its number is within the committed reservation
   * and no lower one is held back: a client moves its cursor to the highest number it received. A
   * new reservation, if one is due, rides the same commit.
   */
  private void add(String ohKey, long seqId, byte[] serialized) {
    Box before = boxes.get(ohKey);
    Box box = before != null ? before : new Box();
    boxes.put(ohKey, box);
    long lastSeq = box.lastSeq;
    long visibleSeq = box.visibleSeq;
    long planned = box.planned;
    boolean early = visibleSeq == lastSeq && seqId <= box.reserved;
    // one that cannot be read is tried again with every item
    long reservation =
        planned - seqId < RESERVED_NUMBERS / 2 || unreadableCounters.contains(ohKey)
            ? seqId + RESERVED_NUMBERS
            : 0;
    if (early) {
      box.visibleSeq = seqId;
    }
    if (reservation != 0) {
      box.planned = reservation;
    }
    boolean[] replaced = {false};
    box.lastSeq = seqId;
    box.count++;
    box.bytes += serialized.length;
    box.unwritten++;
    hold(box, seqId, serialized);
    owner.change(
        () -> {
          release(box, seqId);
          box.lastSeq = lastSeq;
          box.visibleSeq = visibleSeq;
          box.planned = planned;
          box.count--;
          box.bytes -= serialized.length;
          box.unwritten--;
          if (before == null) {
            cached.remove(box);
            boxes.remove(ohKey);
          }
        },
        () -> {
          mailboxItems.put(itemKey(ohKey, seqId), serialized);
          replaced[0] = reservation != 0 && writeCounter(ohKey, reservation);
        },
        () -> {
          box.visibleSeq = Math.max(box.visibleSeq, seqId);
          if (replaced[0]) {
            box.reserved = reservation;
            // also those that were held back for want of a reservation
            box.visibleSeq = Math.max(box.visibleSeq, Math.min(box.lastSeq, reservation));
          }
          written(ohKey, box);
        },
        serialized.length);
  }

  private void hold(Box box, long seqId, byte[] serialized) {
    byte[] old = box.items.put(seqId, serialized);
    int delta = serialized.length - (old == null ? 0 : old.length);
    box.held += delta;
    cachedBytes += delta;
    cached.put(box, Boolean.TRUE);
  }

  private void release(Box box, long seqId) {
    byte[] old = box.items.remove(seqId);
    if (old != null) {
      box.held -= old.length;
      cachedBytes -= old.length;
    }
  }

  /** Takes the items of a mailbox out of memory. */
  private void drop(Box box) {
    cachedBytes -= box.held;
    box.held = 0;
    box.items.clear();
    box.complete = box.count == 0;
    cached.remove(box);
  }

  /** A change of this mailbox is committed. */
  private void written(String ohKey, Box box) {
    box.unwritten--;
    if (boxes.get(ohKey) != box) {
      return;
    }
    if (box.unwritten == 0 && box.waiting == null) {
      if (box.lastSeq == 0 && box.count == 0) {
        drop(box);
        boxes.remove(ohKey);
      } else if (!box.complete) {
        drop(box);
      }
    }
    evict(null);
  }

  /** Drops the least recently used items until the cache fits, but never what is not written. */
  private void evict(Box keep) {
    long excess = cachedBytes - owner.cacheBytes();
    if (excess <= 0) {
      return;
    }
    List<Box> victims = new ArrayList<>();
    for (Box box : cached.keySet()) {
      if (box != keep && box.unwritten == 0 && box.waiting == null) {
        victims.add(box);
        excess -= box.held;
        if (excess <= 0) {
          break;
        }
      }
    }
    victims.forEach(this::drop);
  }

  /**
   * Runs {@code action} under the store lock with the items of the mailbox in memory. A mailbox is
   * read once for all callers that wait for it, at most {@link #MAX_PARALLEL_READS} at a time, and
   * {@code action} runs in the lock section that finishes the read, so on the thread that read. The
   * read is made without the store lock (unless the caller holds it): it may wait for a running
   * commit, but holds up nobody else.
   *
   * @return what {@code action} returned, or {@code refused} if the mailbox would have to be read
   *     and the store is closed
   */
  private <T> T withItems(String ohKey, Supplier<T> action, T refused) {
    while (true) {
      T result = OutboundStore.join(lookAtItems(ohKey, action, refused, Runnable::run));
      // null: the mailbox was replaced meanwhile and has to be looked at again
      if (result != null) {
        return result;
      }
    }
  }

  /**
   * As {@link #withItems} without the wait: a read of the file is made on a virtual thread. The
   * callers of one mailbox are served in the order of their calls. The future is done on return if
   * nothing had to be read, else it may be completed under the store lock.
   */
  private <T> CompletableFuture<T> withItemsLater(String ohKey, Supplier<T> action, T refused) {
    return lookAtItems(ohKey, action, refused, owner.reader())
        .thenCompose(
            result ->
                result != null
                    ? CompletableFuture.completedFuture(result)
                    : CompletableFuture.runAsync(() -> {}, Thread::startVirtualThread)
                        .thenCompose(again -> withItemsLater(ohKey, action, refused)));
  }

  /** One look for {@link #withItems}; {@code reader} is given the read, if one has to be made. */
  private <T> CompletableFuture<T> lookAtItems(
      String ohKey, Supplier<T> action, T refused, Executor reader) {
    boolean nested = owner.holdsLock();
    CompletableFuture<T> answer = new CompletableFuture<>();
    Box toRead =
        owner.read(
            () -> {
              Box box = boxes.get(ohKey);
              // one that is being served: behind those that wait, which keeps their order
              if (box != null && (!box.complete || box.waiting != null && !nested)) {
                if (owner.closed() && !box.complete) {
                  answer.complete(refused);
                  return null;
                }
                if (!nested) {
                  return await(box, ohKey, action, answer);
                }
                // nobody to wait for while holding the lock
                holdAll(box, readStored(ohKey));
              }
              answer.complete(action.get());
              return null;
            });
    if (toRead != null) {
      reader.execute(() -> read(ohKey, toRead));
    }
    return answer;
  }

  /**
   * Adds the caller to those waiting for the read of the mailbox.
   *
   * @return the mailbox if the caller has to read it, {@code null} if another one does
   */
  private <T> Box await(Box box, String ohKey, Supplier<T> action, CompletableFuture<T> answer) {
    boolean first = box.waiting == null;
    if (first) {
      box.waiting = new ArrayList<>();
      synchronized (loadsDone) {
        loads++;
      }
    }
    box.waiting.add(
        failure -> {
          Box now = boxes.get(ohKey);
          if (owner.stale()) {
            // memory must not be used; looking again throws why
            answer.complete(null);
            return;
          }
          if (now != null && !now.complete) {
            if (now == box && failure != null) {
              answer.completeExceptionally(failure);
            } else {
              answer.complete(null);
            }
            return;
          }
          try {
            answer.complete(action.get());
          } catch (Throwable e) {
            answer.completeExceptionally(e);
          }
        });
    return first ? box : null;
  }

  /** Reads the mailbox from the file and answers everybody who waits for it. */
  private void read(String ohKey, Box box) {
    readPlaces.acquireUninterruptibly();
    try {
      Map<Long, byte[]> stored = null;
      Throwable failure = null;
      try {
        beforeRead.accept(ohKey);
        stored = readStored(ohKey);
      } catch (Throwable e) {
        // also a rollback after a failed commit can cut into the read
        failure = e;
        // once for everybody who waits for it
        logger.warn("Could not read a mailbox", e);
      }
      finishRead(ohKey, box, stored, failure);
    } finally {
      readPlaces.release();
      synchronized (loadsDone) {
        loads--;
        loadsDone.notifyAll();
      }
    }
  }

  private Map<Long, byte[]> readStored(String ohKey) {
    Map<Long, byte[]> stored = new HashMap<>();
    mailboxItems
        .subMap(ohPrefix(ohKey), true, ohCeiling(ohKey), false)
        .forEach((key, value) -> stored.put(sequenceOf(key), value));
    return stored;
  }

  private void holdAll(Box box, Map<Long, byte[]> stored) {
    stored.forEach((seqId, value) -> hold(box, seqId, value));
    box.complete = true;
  }

  /**
   * Takes what was read into memory and serves those who wait, each in a lock section of its own:
   * building an answer takes a while, and there may be many.
   */
  private void finishRead(String ohKey, Box box, Map<Long, byte[]> stored, Throwable readFailure) {
    Throwable[] failure = {readFailure};
    owner.locked(
        stale -> {
          // a mailbox that became complete meanwhile is newer than what was read
          if (stale == null && stored != null && boxes.get(ohKey) == box && !box.complete) {
            try {
              holdAll(box, stored);
            } catch (Throwable e) {
              // the waiting callers have to be answered in any case
              failure[0] = e;
            }
          }
        });
    AtomicBoolean done = new AtomicBoolean();
    while (!done.get()) {
      betweenWaiters.run();
      owner.locked(
          stale -> {
            // while some wait, the mailbox is not evicted
            box.waiting.removeFirst().accept(failure[0]);
            // those of a mailbox that could not be read are answered in this section: a caller
            // added later would be given the failure without a read of its own
            while (!box.complete && !box.waiting.isEmpty()) {
              box.waiting.removeFirst().accept(failure[0]);
            }
            if (box.waiting.isEmpty()) {
              box.waiting = null;
              done.set(true);
              if (boxes.get(ohKey) == box) {
                if (!box.complete && box.unwritten == 0) {
                  drop(box);
                }
                evict(null);
              }
            }
          });
    }
  }

  /**
   * Waits for the reads of the file, so that it can be closed; at most {@code maxNanos}.
   *
   * @return whether there is none left
   */
  boolean awaitLoads(long maxNanos) {
    long start = System.nanoTime();
    synchronized (loadsDone) {
      while (loads > 0) {
        long left = maxNanos - (System.nanoTime() - start);
        if (left <= 0) {
          return false;
        }
        try {
          TimeUnit.NANOSECONDS.timedWait(loadsDone, left);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          return false;
        }
      }
      return true;
    }
  }

  /** Whether {@link #fetchMessagesLater} after this sequence id has to wait for the file. */
  boolean needsRead(OhId ohId, long afterSequence) {
    String ohKey = ohId.toHex();
    return owner.read(
        () -> {
          Box box = boxes.get(ohKey);
          return box != null && !box.complete && afterSequence < box.visibleSeq;
        });
  }

  /** Whether the newest item of the mailbox is handed out. */
  boolean newestVisible(OhId ohId) {
    String ohKey = ohId.toHex();
    return owner.read(
        () -> {
          Box box = boxes.get(ohKey);
          return box != null && box.visibleSeq == box.lastSeq;
        });
  }

  /** Callers waiting for the running read of this mailbox, for tests. */
  int waitingFor(OhId ohId) {
    String ohKey = ohId.toHex();
    return owner.read(
        () -> {
          Box box = boxes.get(ohKey);
          return box == null || box.waiting == null ? 0 : box.waiting.size();
        });
  }

  /** Reads waiting for their turn, for tests. */
  int queuedReads() {
    return readPlaces.getQueueLength();
  }

  /**
   * Fetches up to {@code limit} items with {@code sequence_id > afterSequence}, ascending by
   * sequence_id.
   *
   * @param afterSequence 0 = from start; otherwise the last acknowledged sequence_id
   */
  public List<MailItem> fetchMessages(OhId ohId, int limit, long afterSequence) {
    return fetchMessages(ohId, limit, afterSequence, Integer.MAX_VALUE);
  }

  /**
   * As above, but reads no further once the items read are longer than {@code maxBytes}. Entries
   * that cannot be read count against neither limit: a page of them alone would leave the caller's
   * cursor where it is, with readable items behind it.
   *
   * <p>The unreadable entries this call reads are removed: nobody can ever read them, and they
   * would count against the limits of the mailbox for good. So only for a fetch of the mailbox's
   * owner.
   */
  List<MailItem> fetchMessages(OhId ohId, int limit, long afterSequence, int maxBytes) {
    String ohKey = ohId.toHex();
    Map<Long, byte[]> unreadable = new LinkedHashMap<>();
    Supplier<List<MailItem>> fetch =
        () -> readMessages(ohKey, limit, afterSequence, maxBytes, unreadable::put);
    List<MailItem> items = owner.read(fetch);
    if (items == null) {
      items = withItems(ohKey, fetch, new ArrayList<>());
    }
    removeAfterFetch(ohKey, unreadable);
    return items;
  }

  /**
   * As {@link #fetchMessages(OhId, int, long, int)} without the wait for the file, see {@link
   * #withItemsLater}.
   */
  CompletableFuture<List<MailItem>> fetchMessagesLater(
      OhId ohId, int limit, long afterSequence, int maxBytes, BooleanSupplier abandoned) {
    String ohKey = ohId.toHex();
    Map<Long, byte[]> unreadable = new LinkedHashMap<>();
    Supplier<List<MailItem>> fetch =
        () -> readMessages(ohKey, limit, afterSequence, maxBytes, unreadable::put);
    Box meant = current(ohKey);
    List<MailItem> items = owner.read(fetch);
    if (items != null) {
      removeAfterFetch(ohKey, unreadable);
      return CompletableFuture.completedFuture(items);
    }
    Supplier<List<MailItem>> afterWait =
        () -> {
          if (abandoned.getAsBoolean()) {
            return ABANDONED;
          }
          // a mailbox registered anew meanwhile is not the one the cursor belongs to
          return meant != null && removed(meant) ? REMOVED : fetch.get();
        };
    CompletableFuture<List<MailItem>> later = withItemsLater(ohKey, afterWait, new ArrayList<>());
    Function<List<MailItem>, List<MailItem>> removing =
        read -> {
          removeAfterFetch(ohKey, unreadable);
          return read;
        };
    // not on the completing thread, which holds the store lock
    return later.isDone()
        ? later.thenApply(removing)
        : later.thenApplyAsync(removing, Thread::startVirtualThread);
  }

  private void removeAfterFetch(String ohKey, Map<Long, byte[]> unreadable) {
    if (!unreadable.isEmpty()) {
      try {
        removeUnreadable(ohKey, unreadable);
      } catch (RuntimeException e) {
        logger.error("Could not remove unreadable MailItems", e);
      }
    }
  }

  /** The visible items asked for, or {@code null} if the mailbox has to be read first. */
  private List<MailItem> readMessages(
      String ohKey,
      int limit,
      long afterSequence,
      int maxBytes,
      BiConsumer<Long, byte[]> unreadable) {
    Box box = boxes.get(ohKey);
    if (box == null || afterSequence >= box.visibleSeq) {
      return new ArrayList<>();
    }
    if (!box.complete) {
      return null;
    }
    List<MailItem> result = new ArrayList<>();
    long read = 0;
    for (Map.Entry<Long, byte[]> entry :
        box.items.subMap(afterSequence, false, box.visibleSeq, true).entrySet()) {
      if (result.size() >= limit || read > maxBytes) break;
      try {
        result.add(MailItem.parseFrom(entry.getValue()));
        read += entry.getValue().length;
      } catch (InvalidProtocolBufferException e) {
        unreadable.accept(entry.getKey(), entry.getValue());
      }
    }
    if (box.held > 0) {
      cached.get(box);
    }
    evict(null);
    return result;
  }

  /**
   * Removes these entries, those that still hold the bytes that were read. Does not wait for the
   * disk; a failure to write is logged.
   */
  private void removeUnreadable(String ohKey, Map<Long, byte[]> entries) {
    Runnable removal =
        () -> {
          List<Long> removed = new ArrayList<>();
          for (Map.Entry<Long, byte[]> entry : entries.entrySet()) {
            Box box = boxes.get(ohKey);
            if (box != null && Arrays.equals(box.items.get(entry.getKey()), entry.getValue())) {
              remove(ohKey, box, entry.getKey());
              removed.add(entry.getKey());
            }
          }
          if (!removed.isEmpty()) {
            // the sequence ids only: the rest of the key names the mailbox
            logger.error(
                "Removed {} unreadable MailItem(s), sequence ids {} to {}",
                removed.size(),
                removed.get(0),
                removed.get(removed.size() - 1));
          }
        };
    Supplier<Object> later =
        () -> {
          if (!owner.closed()) {
            owner
                .txLater(
                    () -> {
                      removal.run();
                      return null;
                    })
                .durable()
                .whenComplete(
                    (done, failure) -> {
                      if (failure != null) {
                        // a failed commit is logged once by the store
                        logger.debug("Could not remove unreadable MailItems", failure);
                      }
                    });
          }
          return true;
        };
    withItemsLater(ohKey, later, true)
        .whenComplete(
            (done, failure) -> {
              if (failure != null) {
                logger.error("Could not remove unreadable MailItems", failure);
              }
            });
  }

  /** Removes one item held in memory. */
  private void remove(String ohKey, Box box, long seqId) {
    byte[] serialized = box.items.get(seqId);
    release(box, seqId);
    box.count--;
    box.bytes = Math.max(0, box.bytes - serialized.length);
    box.unwritten++;
    owner.change(
        () -> {
          hold(box, seqId, serialized);
          box.count++;
          box.bytes += serialized.length;
          box.unwritten--;
        },
        () -> mailboxItems.remove(itemKey(ohKey, seqId)),
        () -> written(ohKey, box),
        0);
  }

  /** Legacy overload — fetches from start (afterSequence = 0). */
  public List<MailItem> fetchMessages(OhId ohId, int limit) {
    return fetchMessages(ohId, limit, 0);
  }

  /**
   * Deletes all items with {@code sequence_id <= sequenceId} for the given OH.
   *
   * <p>Used by AckFetch to implement delete-after-acknowledge.
   *
   * @return {@code false} if nothing was deleted because the store is closed
   */
  public boolean deleteUpTo(OhId ohId, long sequenceId) {
    String ohKey = ohId.toHex();
    // The items have to be in memory first; the disk is waited for once the lock is free again.
    Box meant = current(ohKey);
    OutboundStore.Committed<Boolean> deleted =
        withItems(ohKey, () -> delete(ohKey, meant, sequenceId), notDeleted());
    OutboundStore.join(deleted.durable());
    return deleted.value();
  }

  /**
   * As {@link #deleteUpTo} without the wait: the future gives the result once it is durable. It may
   * be completed by the writer thread or under the store lock.
   */
  CompletableFuture<Boolean> deleteUpToLater(OhId ohId, long sequenceId) {
    String ohKey = ohId.toHex();
    Box meant = current(ohKey);
    return withItemsLater(ohKey, () -> delete(ohKey, meant, sequenceId), notDeleted())
        .thenCompose(deleted -> deleted.durable().thenApply(done -> deleted.value()));
  }

  private static OutboundStore.Committed<Boolean> notDeleted() {
    return new OutboundStore.Committed<>(false, CompletableFuture.completedFuture(null));
  }

  private Box current(String ohKey) {
    return owner.read(() -> boxes.get(ohKey));
  }

  /**
   * @param meant the mailbox at the time of the request; if it was removed while its items were
   *     being read, the request is not for the one that is there now
   */
  private OutboundStore.Committed<Boolean> delete(String ohKey, Box meant, long sequenceId) {
    return owner.txLater(
        () -> {
          if (owner.closed()) {
            return false;
          }
          Box box = boxes.get(ohKey);
          if (box != null && (meant == null || !removed(meant))) {
            for (Long seqId : new ArrayList<>(box.items.headMap(sequenceId, true).keySet())) {
              remove(ohKey, box, seqId);
            }
          }
          return true;
        });
  }

  /**
   * Deletes all items for the given OH. Package-private: dropping a whole mailbox is only correct
   * together with its handle, which is what {@link OutboundStore#removeHandle(OhId)} does in one
   * transaction.
   */
  void deleteAll(OhId ohId) {
    deleteAll(ohId.toHex());
  }

  /**
   * {@link #deleteAll(OhId)} by persisted key — for the expiry sweep, which must also drop the
   * mailbox of a pre-T129 handle whose key is no longer a valid {@link OhId} (T129).
   */
  void deleteAll(String ohIdHex) {
    owner.tx(
        () -> {
          if (owner.closed()) {
            return;
          }
          overflowFlags.remove(ohIdHex);
          // T40: this is the handle-removal path — the whole mailbox is gone and the client is
          // forced through NOT_FOUND, which resets its cursor to 0 on re-register. Drop the
          // sequence counter so a re-registered mailbox starts fresh at 1. Only removed here.
          Box box = boxes.get(ohIdHex);
          if (box == null || (box.lastSeq == 0 && box.count == 0)) {
            return;
          }
          // a new one, so that nothing still under way for the old one touches it
          Box empty = new Box();
          empty.unwritten = 1;
          empty.removed = box;
          boolean wasCached = cached.remove(box) != null;
          cachedBytes -= box.held;
          boxes.put(ohIdHex, empty);
          box.dropped = true;
          owner.change(
              () -> {
                boxes.put(ohIdHex, box);
                box.dropped = false;
                cachedBytes += box.held;
                if (wasCached) {
                  cached.put(box, Boolean.TRUE);
                }
              },
              () -> {
                mailboxItems
                    .subMap(ohPrefix(ohIdHex), true, ohCeiling(ohIdHex), false)
                    .keySet()
                    .clear();
                writeCounter(ohIdHex, null);
              },
              () -> {
                empty.removed = null;
                written(ohIdHex, empty);
              },
              0);
        });
  }

  /**
   * T40: no sequence id above this one was ever handed out for this OH (0 if none). It is the last
   * one assigned, or, after an open or a failed commit, the end of the reservation; a stale cursor
   * within the reservation is then not recognized. Used by the fetch handler to detect a stale
   * client cursor that is higher than anything ever stored — a symptom of a pre-persistence node
   * restart — and heal it by resetting to 0.
   */
  public long lastAssignedSeq(OhId ohId) {
    String ohKey = ohId.toHex();
    return owner.read(
        () -> {
          Box box = boxes.get(ohKey);
          return box == null ? 0L : box.lastSeq;
        });
  }

  /** Bytes currently accounted for this OH, for tests. */
  long usedBytes(OhId ohId) {
    String ohKey = ohId.toHex();
    return owner.read(
        () -> {
          Box box = boxes.get(ohKey);
          return box == null ? 0L : box.bytes;
        });
  }

  /**
   * Returns {@code true} if deposits into this OH's mailbox were rejected (mailbox full or byte
   * quota reached) since the last call, and clears the overflow flag. This flag is transient — not
   * persisted across restarts.
   */
  public boolean checkAndClearOverflow(OhId ohId) {
    return overflowFlags.remove(ohId.toHex());
  }
}
