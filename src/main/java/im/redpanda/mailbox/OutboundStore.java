package im.redpanda.mailbox;

import im.redpanda.core.ServerContext;
import im.redpanda.mailbox.OutboundHandleStore.HandleRecord;
import im.redpanda.ops.Log;
import java.io.EOFException;
import java.io.IOException;
import java.nio.BufferUnderflowException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.mapdb.DB;
import org.mapdb.DBException;
import org.mapdb.DBMaker;
import org.mapdb.DataInput2;
import org.mapdb.DataOutput2;
import org.mapdb.Serializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * T109: the single transactional owner of the mailbox-hosting state of this node (DDD review §4
 * N-MAILBOX, §7 Top-3 #3).
 *
 * <p>Before T109 the handle registry and the mailbox items lived in two independent MapDB files
 * with independent {@code commit()} calls. A revoke was two commits, so a crash in between left a
 * mailbox without its handle — items nobody can fetch and nobody deletes, because every cleanup
 * path iterates the handles. {@code OutboundHandleStore.cleanupExpired(now, mailboxStore)} existed
 * only to re-align the two files after such a divergence.
 *
 * <p>Now there is <b>one</b> MapDB file holding all three maps, and every write goes through {@link
 * #tx}. {@link OutboundHandleStore} and {@link OutboundMailboxStore} stay as the two read/write
 * facades over that one database; they no longer own a database, a file or a commit.
 *
 * <h2>Slow disks</h2>
 *
 * <p>A commit can take seconds, and MapDB holds up every read of its maps meanwhile. So the state
 * that is worked on is in memory: all handles, per mailbox the next sequence id, the number of
 * items and their bytes, and the items of recently used mailboxes. An operation runs under the
 * store lock and never touches the file there; its changes go to a {@link StoreWriter}, and it
 * counts as done when they are committed, which the caller waits for outside the lock.
 *
 * <p><b>Sequence ids</b> are never used twice for different items. The file holds per mailbox a
 * reservation above the last id used, and after an open or a failed commit the ids go on above it.
 * An item can be fetched before it is durable if its id is within the committed reservation and no
 * lower one is held back; otherwise once it, or a reservation it is within, is committed. A deposit
 * is confirmed to its sender only after the commit, also if the recipient acked it before. A failed
 * commit can take back an item the recipient already has; the sender gets no confirmation and sends
 * it again, and the recipient drops that duplicate.
 *
 * <h2>Invariants</h2>
 *
 * <ol>
 *   <li>A mailbox item exists only while its handle exists. Handle removal (revoke or expiry) and
 *       mailbox deletion are one transaction — see {@link #removeHandle} and {@link
 *       #cleanupExpiredHandles}. There is no API to remove a handle alone.
 *   <li>The persisted sequence watermark ({@code seqCountersV1}) is removed together with the items
 *       of that mailbox (T40 semantics: a re-registered mailbox starts at 1 again).
 *   <li>The state in memory is the persisted maps plus the changes that are not yet written. It is
 *       loaded on open and again after a failed commit (see {@link OutboundHandleStore#reload()}
 *       and {@link OutboundMailboxStore#reload()}). A throwing transaction takes back its own
 *       changes only. A handle record that cannot be read is never deleted: it counts as not there
 *       and its mailbox is kept with it. For a sequence watermark that cannot be read, the numbers
 *       go on from the current time, see {@link OutboundMailboxStore#reload()}. The source each
 *       handle is attributed to (T211, {@link OutboundHandleStore#createdBy}: its creator, or the
 *       first source that renews it while unattributed) is in memory only, empty on open, and after
 *       a failed commit keeps only the handles that still exist. The overflow flags are
 *       deliberately transient (they mean "deposits were rejected since the last fetch").
 * </ol>
 *
 * <p><b>Storage format:</b> the database file is {@code data/outbound_v2_<port>.mapdb}; every value
 * in it is explicit bytes (T117: the handle records are JSON in the {@code handlesV2} map, the
 * mailbox items already were). Older files ({@code outbound_<port>.mapdb} of T109, and its two
 * pre-T109 ancestors) are not read and not migrated (user decision 2026-09-01: no users yet, so
 * persisted node state may be dropped). A node that finds them logs a hint and starts with an empty
 * registry; clients heal via NOT_FOUND → re-register. The file name is bumped rather than only the
 * map name, because keeping the mailbox items of a file whose handles are unreadable would break
 * invariant 1 below.
 *
 * <p><b>A file whose content is damaged</b>, so that it cannot be opened or walked, is renamed to
 * {@code <name>.damaged-<time>}, together with what MapDB keeps beside it, and a new one is
 * started. A failure that says nothing about the content (permissions, the disk, a newer format, a
 * lock, memory) renames nothing, see {@link #damaged}. If no new file can be made, the old one is
 * put back. Without a file the store runs in memory and refuses every registration and deposit.
 *
 * <p><b>In-memory mode</b> ({@link #inMemory()}, tests only) uses plain Java maps. It has the same
 * locking and undo, but no writer thread: changes reach the maps at the end of the transaction.
 */
public final class OutboundStore {

  private static final Logger logger = LoggerFactory.getLogger(OutboundStore.class);

  private static final String DB_SUFFIX = ".mapdb";

  /** {@code null} in in-memory mode and if the store is {@link #unusable}. */
  private final DB db;

  /** The store should be on file and is not: nothing it took would survive a restart. */
  private final boolean unusable;

  /**
   * The three persisted maps of this store. Not {@code final} only because the constructor may try
   * a second file or take in-memory maps; they are never replaced afterwards.
   */
  private Map<String, HandleRecord> handleMap;

  private NavigableMap<String, byte[]> itemMap;
  private Map<String, Long> seqWatermarkMap;

  private final OutboundHandleStore handleStore;
  private final OutboundMailboxStore mailboxStore;

  /**
   * Guards the state in memory and the writer. Never held across an access to the file, except to
   * recover from a failed commit. Reentrant: {@link #removeHandle} and {@link
   * #cleanupExpiredHandles} call facade methods that open a nested {@link #tx}.
   */
  private final ReentrantLock lock = new ReentrantLock();

  /** Whether a transaction is running: only the outermost one hands its changes to the writer. */
  private boolean inTx;

  private final List<StoreWriter.Change> txChanges = new ArrayList<>();
  private final List<Runnable> txUndo = new ArrayList<>();

  /** The state in memory could not be rebuilt after a failed commit and must not be used. */
  private boolean stale;

  /** A commit failed and its changes are not yet rolled back in the file. */
  private boolean rollbackDue;

  /** Run before the file is rolled back; a test fails the rollback here. */
  volatile Runnable beforeRollback = () -> {};

  private final StoreWriter writer;

  /** Follow-ups of {@link #whenDone} not yet run; guarded by {@code followUpsDone}. */
  private int followUps;

  private final Object followUpsDone = new Object();

  /** Items are cached up to this many bytes; a test may set less. */
  private final long cacheBytes;

  private static final long CACHE_BYTES = 32L * 1024 * 1024;

  private OutboundStore(String dbPath, Consumer<Runnable> commit, long cacheBytes) {
    Opened file = dbPath == null ? null : openOrStartAnew(dbPath);
    this.unusable = dbPath != null && file == null;
    DB opened = null;
    OutboundHandleStore handles;
    OutboundMailboxStore mailbox;
    if (file != null) {
      opened = file.db();
      handles = file.handles();
      mailbox = file.mailbox();
    } else {
      // All-or-nothing: either all three maps are database-backed or none of them is. A mixed
      // state (open database, in-memory map) would silently drop writes of one map on restart.
      handleMap = new ConcurrentHashMap<>();
      itemMap = new ConcurrentSkipListMap<>();
      seqWatermarkMap = new ConcurrentHashMap<>();
      handles = new OutboundHandleStore(this, handleMap);
      mailbox = new OutboundMailboxStore(this, itemMap, seqWatermarkMap);
    }
    this.db = opened;
    this.handleStore = handles;
    this.mailboxStore = mailbox;
    // in memory the maps are the cache
    this.cacheBytes = opened == null ? 0 : cacheBytes;
    DB database = opened;
    this.writer =
        new StoreWriter(
            lock, database == null ? null : () -> commit.accept(database::commit), this::recover);
    handleStore.reportUnreadable();
    mailboxStore.reportUnreadable();
  }

  private record Opened(DB db, OutboundHandleStore handles, OutboundMailboxStore mailbox) {}

  /** Opens the file and loads the state in memory from it; closes the file again if that fails. */
  private Opened openFile(String dbPath) throws IOException {
    Path parent = Path.of(dbPath).getParent();
    if (parent != null) {
      Files.createDirectories(parent);
    }
    DB opened = DBMaker.fileDB(dbPath).transactionEnable().make();
    boolean done = false;
    try {
      handleMap = openHandles(opened);
      itemMap =
          opened.treeMap("mailboxItemsV2", Serializer.STRING, Serializer.BYTE_ARRAY).createOrOpen();
      seqWatermarkMap =
          opened.hashMap("seqCountersV1", Serializer.STRING, Serializer.LONG).createOrOpen();
      // Commit the (possibly just created) map structures immediately. createOrOpen writes the
      // map roots inside the open transaction; without this commit the first rollback would
      // discard them and every later access to the map would fail with DBException$GetVoid.
      opened.commit();
      Opened result =
          new Opened(
              opened,
              new OutboundHandleStore(this, handleMap),
              new OutboundMailboxStore(this, itemMap, seqWatermarkMap));
      done = true;
      return result;
    } finally {
      if (!done) {
        closeQuietly(opened);
      }
    }
  }

  /**
   * Opens the store file. A damaged one is renamed, never deleted, and a new one takes its place.
   *
   * @return {@code null} if there is no file to work with
   */
  private Opened openOrStartAnew(String dbPath) {
    Path backup = null;
    try {
      reportSetAside(Path.of(dbPath));
      try {
        return openFile(dbPath);
      } catch (Throwable e) {
        // a damaged file also fails with errors
        if (!damaged(e) || !Files.isRegularFile(Path.of(dbPath))) {
          throw e;
        }
        Log.sentry(e);
        backup = setAside(Path.of(dbPath));
        Opened fresh;
        try {
          fresh = openFile(dbPath);
        } catch (Throwable noNewFile) {
          // then the file was perhaps not what failed, for example on a full disk
          putBack(Path.of(dbPath), backup);
          backup = null;
          throw noNewFile;
        }
        logger.error(
            "The outbound store at {} could not be read and was renamed to {}; going on with a new,"
                + " empty one",
            dbPath,
            backup,
            e);
        return fresh;
      }
    } catch (Throwable e) {
      Log.sentry(e);
      logger.error(
          "Failed to open the outbound store at {}{}; refusing all registrations and deposits",
          dbPath,
          backup == null ? "" : " (the old file is now " + backup + ")",
          e);
      return null;
    }
  }

  /**
   * Whether a failure to open says that the content of the file is damaged. Anything else, a
   * failure not known here included, leaves the file as it is.
   */
  static boolean damaged(Throwable failure) {
    boolean content = false;
    for (Throwable t = failure; t != null; t = t.getCause()) {
      if (t instanceof OutOfMemoryError) {
        return false;
      }
      content |=
          t instanceof DBException.DataCorruption
              || t instanceof DBException.GetVoid
              || t instanceof DBException.SerializationError
              || t instanceof DBException.WrongFormat
              // a file that ends too early
              || t instanceof DBException.VolumeEOF
              || t instanceof EOFException
              // what reading nonsense ends in
              || t instanceof AssertionError
              || t instanceof IndexOutOfBoundsException
              || t instanceof NegativeArraySizeException
              || t instanceof BufferUnderflowException
              || t instanceof IllegalArgumentException
              || t instanceof ClassCastException
              || t instanceof NullPointerException;
    }
    return content;
  }

  /** A start without a store file, but with one that was set aside, is worth a look. */
  private static void reportSetAside(Path file) throws IOException {
    Path directory = file.toAbsolutePath().getParent();
    if (Files.exists(file) || !Files.isDirectory(directory)) {
      return;
    }
    String prefix = file.getFileName() + ".damaged-";
    try (Stream<Path> siblings = Files.list(directory)) {
      List<Path> setAside =
          siblings
              .filter(p -> p.getFileName().toString().startsWith(prefix))
              .filter(p -> !p.getFileName().toString().contains(".wal"))
              .sorted()
              .toList();
      if (!setAside.isEmpty()) {
        logger.error("There is no outbound store at {}, but it was set aside: {}", file, setAside);
      }
    }
  }

  /**
   * Renames the file, and what MapDB keeps beside it ({@code <name>.wal.<n>}), to a name that is
   * free. Nothing that is there is overwritten.
   *
   * @return the new name of the file
   */
  static Path setAside(Path file) throws IOException {
    String name = file.getFileName().toString();
    String stem = name + ".damaged-" + System.currentTimeMillis();
    Path backup = file.resolveSibling(stem);
    for (int i = 1; Files.exists(backup); i++) {
      backup = file.resolveSibling(stem + "-" + i);
    }
    logger.warn("Renaming the outbound store {} to {}", file, backup);
    move(file, backup);
    return backup;
  }

  /** Undoes {@link #setAside}; what the failed attempt to make a new file left is removed. */
  static void putBack(Path file, Path backup) throws IOException {
    Files.deleteIfExists(file);
    for (Path path : beside(file)) {
      Files.delete(path);
    }
    move(backup, file);
  }

  private static void move(Path from, Path to) throws IOException {
    List<Path> beside = beside(from);
    Files.move(from, to);
    for (Path path : beside) {
      String suffix =
          path.getFileName().toString().substring(from.getFileName().toString().length());
      Files.move(path, to.resolveSibling(to.getFileName() + suffix));
    }
  }

  /** What MapDB keeps beside the file. */
  private static List<Path> beside(Path file) throws IOException {
    String prefix = file.getFileName() + ".wal";
    try (Stream<Path> siblings = Files.list(file.toAbsolutePath().getParent())) {
      return siblings.filter(p -> p.getFileName().toString().startsWith(prefix)).toList();
    }
  }

  /**
   * Explicit MapDB serializer for the handle records (T117/TD111): the record is stored as its own
   * JSON bytes instead of a Java object stream, so no fully qualified class name reaches the disk.
   */
  private static final Serializer<HandleRecord> HANDLE_RECORD_SERIALIZER =
      new Serializer<>() {
        @Override
        public void serialize(DataOutput2 out, HandleRecord value) throws IOException {
          Serializer.BYTE_ARRAY.serialize(out, value.toJsonBytes());
        }

        @Override
        public HandleRecord deserialize(DataInput2 in, int available) throws IOException {
          try {
            return HandleRecord.fromJsonBytes(Serializer.BYTE_ARRAY.deserialize(in, available));
          } catch (Throwable e) {
            // thrown on, it would fail every put of this key: MapDB reads the old value
            return OutboundHandleStore.UNREADABLE;
          }
        }
      };

  private static Map<String, HandleRecord> openHandles(DB db) {
    return db.hashMap("handlesV2", Serializer.STRING, HANDLE_RECORD_SERIALIZER).createOrOpen();
  }

  /** Opens (or creates) the outbound store of this node under {@code data/}. */
  public static OutboundStore forContext(ServerContext context) {
    int port = context.getPort();
    logStaleLegacyStores(port);
    return new OutboundStore("data/outbound_v2_" + port + DB_SUFFIX, Runnable::run, CACHE_BYTES);
  }

  /** In-memory store without persistence — for tests. */
  public static OutboundStore inMemory() {
    return new OutboundStore(null, Runnable::run, 0);
  }

  /** File-backed store at an explicit path — for restart/atomicity tests. */
  static OutboundStore fileBacked(String dbPath) {
    return fileBacked(dbPath, Runnable::run);
  }

  /** As {@link #fileBacked(String)}; {@code commit} is given every commit of the file to run. */
  static OutboundStore fileBacked(String dbPath, Consumer<Runnable> commit) {
    return fileBacked(dbPath, commit, CACHE_BYTES);
  }

  /** As {@link #fileBacked(String, Consumer)} with a smaller cache of items. */
  static OutboundStore fileBacked(String dbPath, Consumer<Runnable> commit, long cacheBytes) {
    return new OutboundStore(dbPath, commit, cacheBytes);
  }

  /** The handle registry facade (oh_id → {@link HandleRecord}). */
  public OutboundHandleStore handles() {
    return handleStore;
  }

  /** The mailbox facade (items and sequence watermarks per oh_id). */
  public OutboundMailboxStore mailbox() {
    return mailboxStore;
  }

  /**
   * Removes a handle together with its whole mailbox in one transaction (revoke, and the per-handle
   * step of the expiry cleanup). This is the only way to remove a handle: invariant 1 above cannot
   * be violated by a caller, and a crash mid-way leaves either both or neither.
   *
   * @return {@code false} if nothing was removed because the store is closed or the stored record
   *     of the handle cannot be read
   */
  public boolean removeHandle(OhId ohId) {
    return removeHandle(ohId.toHex());
  }

  /** {@link #removeHandle(OhId)} by persisted key, see {@link #cleanupExpiredHandles(long)}. */
  private boolean removeHandle(String key) {
    return tx(
        () -> {
          if (closed() || handleStore.keptUnreadable(key)) {
            return false;
          }
          handleStore.remove(key);
          mailboxStore.deleteAll(key);
          return true;
        });
  }

  /**
   * Removes every handle that expired before {@code now} together with its mailbox, in one
   * transaction.
   *
   * <p>This replaces the pre-T109 {@code cleanupExpired(now, mailboxStore)} re-alignment: it is no
   * longer a repair job that reconciles two files, just the periodic expiry of leases (invariant 1
   * holds at every commit, so there is nothing left to re-align).
   *
   * @return the number of handles removed
   */
  public int cleanupExpiredHandles(long now) {
    return tx(
        () -> {
          if (closed()) {
            return 0;
          }
          // Snapshot first: the removals below mutate the handle map. Raw keys, so a pre-T129
          // handle whose oh_id is not 20 bytes (no longer a valid OhId) still expires (T129).
          List<String> expired = handleStore.expiredKeysBefore(now);
          for (String key : expired) {
            removeHandle(key);
          }
          return expired.size();
        });
  }

  /** As {@link #removeHandle(OhId)} without the wait, see {@link #txLater}. */
  Committed<Boolean> removeHandleLater(OhId ohId) {
    return txLater(() -> removeHandle(ohId.toHex()));
  }

  /**
   * Runs {@code then} once {@code future} is done: at once on the calling thread if it is already,
   * else on a virtual thread of its own, as it may block and the future may be completed by the
   * writer thread or under the store lock. {@link #close} waits for it.
   */
  <T> void whenDone(CompletableFuture<T> future, BiConsumer<T, Throwable> then) {
    if (future.isDone()) {
      T value = null;
      Throwable failure = null;
      try {
        value = join(future);
      } catch (RuntimeException | Error e) {
        failure = e;
      }
      then.accept(value, failure);
      return;
    }
    synchronized (followUpsDone) {
      followUps++;
    }
    future.whenCompleteAsync(
        (value, failure) -> {
          try {
            then.accept(value, failure);
          } catch (Throwable t) {
            Log.sentry(t);
            logger.error("Following up on the outbound store failed", t);
          } finally {
            synchronized (followUpsDone) {
              followUps--;
              followUpsDone.notifyAll();
            }
          }
        },
        Thread::startVirtualThread);
  }

  /** Waits for what {@link #whenDone} has still to run, at most {@code maxNanos}. */
  private void awaitFollowUps(long maxNanos) {
    long start = System.nanoTime();
    synchronized (followUpsDone) {
      while (followUps > 0) {
        long left = maxNanos - (System.nanoTime() - start);
        if (left <= 0) {
          return;
        }
        try {
          TimeUnit.NANOSECONDS.timedWait(followUpsDone, left);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          return;
        }
      }
    }
  }

  /** The result of a transaction and when its changes are durable. */
  record Committed<T>(T value, CompletableFuture<Void> durable) {}

  /** Runs {@code body} under the store lock, for reading the state in memory. */
  <T> T read(Supplier<T> body) {
    lock.lock();
    try {
      refreshIfStale();
      return body.get();
    } finally {
      lock.unlock();
    }
  }

  /**
   * @see #tx(Supplier)
   */
  void tx(Runnable body) {
    tx(
        () -> {
          body.run();
          return null;
        });
  }

  /**
   * Runs {@code body} as one transaction and returns when its changes are durable. Nested calls
   * join the enclosing transaction; only the outermost one waits, outside the store lock. A
   * transaction that changed nothing neither writes nor waits.
   *
   * <p>A throwing body has its own changes taken back and nothing written. If the commit fails,
   * every operation that is not yet durable fails with its exception.
   */
  <T> T tx(Supplier<T> body) {
    Committed<T> committed = txLater(body);
    join(committed.durable());
    return committed.value();
  }

  /** {@link CompletableFuture#join()} that throws what failed, unwrapped. */
  static <T> T join(CompletableFuture<T> future) {
    try {
      return future.join();
    } catch (CompletionException e) {
      if (e.getCause() instanceof RuntimeException cause) {
        throw cause;
      }
      if (e.getCause() instanceof Error cause) {
        throw cause;
      }
      throw e;
    }
  }

  /**
   * As {@link #tx(Supplier)} without the wait: the changes are visible in memory on return. Code
   * depending on the returned future may run on the writer thread and must not block there.
   */
  <T> Committed<T> txLater(Supplier<T> body) {
    lock.lock();
    try {
      refreshIfStale();
      if (inTx) {
        return new Committed<>(body.get(), CompletableFuture.completedFuture(null));
      }
      inTx = true;
      boolean done = false;
      try {
        T result = body.get();
        CompletableFuture<Void> durable =
            txChanges.isEmpty()
                ? CompletableFuture.completedFuture(null)
                : writer.submit(txChanges).copy();
        done = true;
        return new Committed<>(result, durable);
      } finally {
        if (!done) {
          for (int i = txUndo.size() - 1; i >= 0; i--) {
            txUndo.get(i).run();
          }
        }
        txChanges.clear();
        txUndo.clear();
        inTx = false;
      }
    } finally {
      lock.unlock();
    }
  }

  /**
   * Records one change of the running transaction, which the caller has made in memory.
   *
   * @param undo takes it back in memory, should the transaction throw
   * @param write puts it into the file maps, on the writer thread
   * @param durable runs under the store lock once it is committed
   */
  void change(Runnable undo, Runnable write, Runnable durable, int bytes) {
    txUndo.add(undo);
    txChanges.add(new StoreWriter.Change(write, durable, bytes));
  }

  /**
   * Whether new deposits and registrations are refused: the store is {@link #unusable}, or see
   * {@link StoreWriter#refuses()}.
   */
  boolean refusesWrites() {
    return unusable || writer.refuses();
  }

  /**
   * Whether the file of the store could not be opened. Which mailboxes are here is not known then,
   * so no deposit may count as accepted, not even one for forwarding.
   */
  boolean unusable() {
    return unusable;
  }

  /**
   * Runs {@code body} under the store lock like {@link #read}, but also if the state in memory
   * cannot be rebuilt; {@code body} is given that failure, else {@code null}.
   */
  void locked(Consumer<Throwable> body) {
    lock.lock();
    try {
      Throwable failure = null;
      try {
        refreshIfStale();
      } catch (Throwable t) {
        failure = t;
      }
      body.accept(failure);
    } finally {
      lock.unlock();
    }
  }

  /** Whether the state in memory could not be rebuilt. The store lock is held. */
  boolean stale() {
    return stale;
  }

  /** Whether the store is closing or closed and changes nothing any more. */
  boolean closed() {
    lock.lock();
    try {
      return writer.closing();
    } finally {
      lock.unlock();
    }
  }

  /** Whether the running thread holds the store lock. */
  boolean holdsLock() {
    return lock.isHeldByCurrentThread();
  }

  /** Where a read of the items is made for a caller that does not wait: in memory, at once. */
  Executor reader() {
    return db == null ? Runnable::run : Thread::startVirtualThread;
  }

  long cacheBytes() {
    return cacheBytes;
  }

  /** After a failed commit: rolls the file back and rebuilds the state in memory from it. */
  private void recover() {
    stale = true;
    rollbackDue = true;
    refreshIfStale();
  }

  /**
   * Both steps are tried again until they succeed. Before the rollback the file still holds what
   * was not committed, so nothing is read from it then. A closing store changes nothing any more
   * and is left as it is; fetches stay within the reserved sequence ids.
   */
  private void refreshIfStale() {
    if (stale && !writer.closing()) {
      rollback();
      mailboxStore.reload();
      handleStore.reload();
      stale = false;
    }
  }

  private void rollback() {
    if (rollbackDue) {
      beforeRollback.run();
      if (db != null && !db.isClosed()) {
        db.rollback();
      }
      rollbackDue = false;
    }
  }

  /** Accepts nothing more, writes what is pending and closes the database. */
  public void close() {
    close(Long.MAX_VALUE);
  }

  /**
   * As {@link #close()}, waiting until {@code deadlineNanos} ({@link System#nanoTime()}) at most.
   * After that the database is left open for the writer, and the end of the process cuts it off.
   */
  public void closeBy(long deadlineNanos) {
    close(Math.max(0, deadlineNanos - System.nanoTime()));
  }

  private void close(long maxNanos) {
    long start = System.nanoTime();
    if (!writer.close(maxNanos)
        || !mailboxStore.awaitLoads(maxNanos - (System.nanoTime() - start))) {
      logger.warn("outbound store not closed: the disk is still busy");
      return;
    }
    awaitFollowUps(maxNanos - (System.nanoTime() - start));
    lock.lock();
    try {
      try {
        rollback();
      } catch (Throwable t) {
        Log.sentry(t);
        logger.error("Rollback of the outbound store failed", t);
      }
      closeQuietly(db);
    } finally {
      lock.unlock();
    }
  }

  private static void closeQuietly(DB db) {
    if (db != null && !db.isClosed()) {
      try {
        db.close();
      } catch (Throwable t) {
        Log.sentry(t);
        logger.error("Closing the outbound store failed", t);
      }
    }
  }

  /**
   * Logs the pre-T109 store files if they are still on disk. They are neither read nor migrated
   * (see the class comment) and can be deleted; the node comes up with an empty handle registry.
   */
  private static void logStaleLegacyStores(int port) {
    for (String legacy :
        new String[] {
          "data/outbound_handles_" + port + DB_SUFFIX,
          "data/outbound_mailbox_" + port + DB_SUFFIX,
          "data/outbound_" + port + DB_SUFFIX
        }) {
      if (Files.exists(Path.of(legacy))) {
        logger.info(
            "ignoring stale outbound store {}: it is no longer read and can be deleted", legacy);
      }
    }
  }
}
