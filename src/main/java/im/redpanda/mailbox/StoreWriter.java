package im.redpanda.mailbox;

import im.redpanda.ops.Log;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Writes the changes of an {@link OutboundStore} to its file, on one thread of its own.
 *
 * <p>Changes are collected in an open batch; the thread takes the whole batch, applies it and
 * commits once, so everything that arrives while a commit runs shares the next one. The file is
 * written by this thread only, and never while the store lock is held. The one exception is the
 * rollback after a failed commit.
 *
 * <p>Without a commit action (in-memory store) there is no thread: a batch is applied at once.
 */
final class StoreWriter {

  private static final Logger logger = LoggerFactory.getLogger(StoreWriter.class);

  /** Above either bound the store takes no new deposits and registrations. */
  static final long MAX_PENDING_BYTES = 16L * 1024 * 1024;

  static final int MAX_PENDING_OPERATIONS = 10_000;

  private static final long REFUSAL_LOG_INTERVAL_NANOS = TimeUnit.MINUTES.toNanos(1);

  /**
   * One change of one operation: {@code write} puts it into the file maps (writer thread, no lock),
   * {@code durable} runs under the store lock once it is committed.
   */
  record Change(Runnable write, Runnable durable, int bytes) {}

  private static final class Batch {
    final List<Change> changes = new ArrayList<>();
    final CompletableFuture<Void> durable = new CompletableFuture<>();
    int operations;
    long bytes;
  }

  /** The store lock; guards every field below. */
  private final ReentrantLock lock;

  private final Condition work;

  /** Commits the file; {@code null} without a thread. */
  private final Runnable commit;

  /** Rolls the file back and rebuilds the store from it; runs under the store lock. */
  private final Runnable recover;

  private final Thread thread;

  private Batch open = new Batch();
  private int pendingOperations;
  private long pendingBytes;
  private boolean closing;
  private long refused;
  private long lastRefusalLog;

  StoreWriter(ReentrantLock lock, Runnable commit, Runnable recover) {
    this.lock = lock;
    this.work = lock.newCondition();
    this.commit = commit;
    this.recover = recover;
    this.thread =
        commit == null
            ? null
            : Thread.ofPlatform().name("mailbox-store-writer").daemon().start(this::run);
  }

  /**
   * Takes over the changes of one operation. The store lock is held.
   *
   * @return completes when they are durable, exceptionally if they are lost
   */
  CompletableFuture<Void> submit(List<Change> changes) {
    if (closing) {
      throw new IllegalStateException("the outbound store is closed");
    }
    if (thread == null) {
      changes.forEach(change -> change.write().run());
      changes.forEach(change -> change.durable().run());
      return CompletableFuture.completedFuture(null);
    }
    long bytes = changes.stream().mapToLong(Change::bytes).sum();
    open.changes.addAll(changes);
    open.operations++;
    open.bytes += bytes;
    pendingOperations++;
    pendingBytes += bytes;
    work.signalAll();
    return open.durable;
  }

  /** Whether {@link #close} was called. The store lock is held. */
  boolean closing() {
    return closing;
  }

  /**
   * Whether a new deposit or registration has to be refused: too much is waiting for the file, or
   * the store is closing. The store lock is held.
   */
  boolean refuses() {
    if (!closing
        && pendingOperations < MAX_PENDING_OPERATIONS
        && pendingBytes < MAX_PENDING_BYTES) {
      return false;
    }
    refused++;
    long now = System.nanoTime();
    if (lastRefusalLog == 0 || now - lastRefusalLog >= REFUSAL_LOG_INTERVAL_NANOS) {
      logger.warn(
          "mailbox store busy (slow disk or closing): refused {} write(s) since the last report,"
              + " {} operations and {} bytes waiting",
          refused,
          pendingOperations,
          pendingBytes);
      refused = 0;
      lastRefusalLog = now;
    }
    return true;
  }

  /**
   * Accepts nothing more and waits until everything pending is written.
   *
   * @return whether the writer is done; {@code false} if {@code maxNanos} passed first
   */
  boolean close(long maxNanos) {
    lock.lock();
    try {
      closing = true;
      work.signalAll();
    } finally {
      lock.unlock();
    }
    if (thread == null) {
      return true;
    }
    boolean interrupted = false;
    long start = System.nanoTime();
    long left = maxNanos;
    while (thread.isAlive() && left > 0) {
      try {
        TimeUnit.NANOSECONDS.timedJoin(thread, left);
      } catch (InterruptedException e) {
        interrupted = true;
      }
      left = maxNanos - (System.nanoTime() - start);
    }
    if (interrupted) {
      Thread.currentThread().interrupt();
    }
    return !thread.isAlive();
  }

  private void run() {
    while (true) {
      Batch batch = null;
      try {
        batch = take();
        if (batch == null) {
          return;
        }
        write(batch);
      } catch (Throwable t) {
        try {
          fail(batch, t);
        } catch (Throwable again) {
          // nothing may end this thread: without it no change would ever be written
          logger.error("Failing a batch of the outbound store failed", again);
        }
      }
    }
  }

  /** The open batch, waiting for one; {@code null} once closing and nothing is left. */
  private Batch take() {
    lock.lock();
    try {
      while (open.changes.isEmpty()) {
        if (closing) {
          return null;
        }
        work.awaitUninterruptibly();
      }
      Batch batch = open;
      open = new Batch();
      return batch;
    } finally {
      lock.unlock();
    }
  }

  private void write(Batch batch) {
    batch.changes.forEach(change -> change.write().run());
    commit.run();
    lock.lock();
    try {
      batch.changes.forEach(change -> change.durable().run());
      pendingOperations -= batch.operations;
      pendingBytes -= batch.bytes;
    } finally {
      lock.unlock();
    }
    batch.durable.complete(null);
  }

  /**
   * The batch is lost, and with it what was added to the open one meanwhile, which builds on it.
   * Every waiting caller gets the failure.
   */
  private void fail(Batch batch, Throwable failure) {
    List<Batch> lost = new ArrayList<>();
    try {
      lock.lock();
      try {
        if (batch != null) {
          lost.add(batch);
        }
        lost.add(open);
        open = new Batch();
        pendingOperations = 0;
        pendingBytes = 0;
        recover.run();
      } catch (Throwable t) {
        failure.addSuppressed(t);
      } finally {
        lock.unlock();
      }
      Log.sentry(failure);
      logger.error(
          "Writing the outbound store failed, {} operation(s) lost",
          lost.stream().mapToInt(b -> b.operations).sum(),
          failure);
    } finally {
      // whatever happened above, nobody is left waiting
      lost.forEach(b -> b.durable.completeExceptionally(failure));
    }
  }
}
