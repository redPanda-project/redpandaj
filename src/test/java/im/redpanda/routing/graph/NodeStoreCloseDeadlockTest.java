package im.redpanda.routing.graph;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.LocalSettings;
import im.redpanda.core.ServerContext;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.Security;
import java.util.Arrays;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mapdb.DB;
import org.mapdb.HTreeMap;

/**
 * T214: {@code NodeStore.close()} hung once in a surefire fork, and the same close runs hourly in
 * {@code ServerRestartJob}.
 *
 * <p>The mechanism, in MapDB 3.1.0: {@code HTreeMap.close()} takes the write lock of every segment
 * ({@code Utils.lockWriteAll(locks)}) and, still holding them, calls {@code DB.close()}, which
 * shuts down the expiry executor and waits for it ({@code awaitTermination(1, DAYS)} in a loop).
 * The expiry tasks MapDB scheduled on that executor run {@code segmentWrite(segment) {
 * expireEvictSegment(segment) }}, i.e. they need exactly those segment locks. A task that the
 * executor started before the shutdown but that reaches the lock after the closer took it can never
 * finish, and the closer never stops waiting for it.
 *
 * <p>The natural window (lock-all done, {@code executor.shutdown()} not yet called) is tiny, which
 * is why it was seen once. This test makes it wide and deterministic without touching MapDB: it
 * holds the on-heap tier's {@code DB.lock}, the lock {@code DB.close()} takes right before it shuts
 * the executor down. The closer then parks there with all on-heap segment locks held, the next
 * periodic on-heap eviction (every 10 s per segment, 8 segments) parks on one of those locks, and
 * only then is {@code DB.lock} released. A close that stops the executor before it takes any tier
 * lock never gets into that state: the test then just releases {@code DB.lock} once the executor
 * has terminated.
 *
 * <p>The port is unique to this class: the cache file name is derived from it and the surefire
 * forks share a working directory (see the T70 fork-CWD collision).
 */
class NodeStoreCloseDeadlockTest {

  private static final int PORT = 59717;
  private static final long STEP_TIMEOUT_MS = TimeUnit.SECONDS.toMillis(30);

  static {
    Security.addProvider(new org.bouncycastle.jce.provider.BouncyCastleProvider());
  }

  private final Path cachePath = Path.of(NodeStore.nodeCachePath(PORT));
  private NodeStore nodeStore;
  private Thread closer;

  @BeforeEach
  void cleanCache() throws IOException {
    Files.createDirectories(cachePath.getParent());
    Files.deleteIfExists(cachePath);
  }

  @AfterEach
  void tearDown() throws Exception {
    if (closer != null && closer.isAlive()) {
      // The red case: free the parked closer. DB.close()'s awaitTermination throws on interrupt,
      // HTreeMap.close() releases its segment locks in its finally block, the eviction task
      // finishes and the executor terminates.
      closer.interrupt();
      closer.join(STEP_TIMEOUT_MS);
    }
    if (nodeStore != null && !nodeStore.isClosed()) {
      nodeStore.close();
    }
    Files.deleteIfExists(cachePath);
  }

  @Test
  void close_whileAnEvictionTaskWaitsForATierLock_doesNotDeadlock() throws Exception {
    assertDoesNotDeadlock(NodeStore::close);
  }

  /** T237: the shutdown variant takes the same tier locks, after a flush. */
  @Test
  void saveAndClose_whileAnEvictionTaskWaitsForATierLock_doesNotDeadlock() throws Exception {
    assertDoesNotDeadlock(NodeStore::saveAndClose);
  }

  private void assertDoesNotDeadlock(Consumer<NodeStore> close) throws Exception {
    ServerContext serverContext = new ServerContext();
    serverContext.setPort(PORT);
    serverContext.setLocalSettings(new LocalSettings());
    nodeStore = NodeStore.buildWithDiskCache(serverContext);
    serverContext.setNodeStore(nodeStore);

    HTreeMap<?, ?> onHeap = field(nodeStore, "onHeap");
    ReadWriteLock[] segmentLocks = field(onHeap, "locks");
    DB dbOnHeap = field(nodeStore, "dbonHeap");
    ReentrantReadWriteLock dbLock = field(dbOnHeap, "lock");
    ExecutorService expiryExecutor = field(nodeStore, "threadPool");

    AtomicReference<Throwable> closeFailure = new AtomicReference<>();
    closer =
        new Thread(
            () -> {
              try {
                close.accept(nodeStore);
              } catch (Throwable t) {
                closeFailure.set(t);
              }
            },
            "NodeStore.close-under-test");
    closer.setDaemon(true);

    dbLock.writeLock().lock();
    try {
      closer.start();

      // The closer is inside HTreeMap.close() -> DB.close(): every on-heap segment lock is taken
      // (by the closer, the test thread holds none) and it waits for DB.lock.
      assertThat(
              awaitTrue(
                  () ->
                      Arrays.stream(segmentLocks)
                          .allMatch(l -> ((ReentrantReadWriteLock) l).isWriteLocked())))
          .as("the closer reaches the on-heap tier's DB.close()")
          .isTrue();

      // Unfixed: a periodic on-heap eviction starts and parks on one of those segment locks.
      // Fixed: the executor was stopped before any tier lock was taken.
      assertThat(
              awaitTrue(
                  () ->
                      expiryExecutor.isTerminated()
                          || Arrays.stream(segmentLocks)
                              .anyMatch(l -> ((ReentrantReadWriteLock) l).hasQueuedThreads())))
          .as("an eviction task waits for a segment lock, or the executor is already gone")
          .isTrue();
    } finally {
      dbLock.writeLock().unlock();
    }

    closer.join(STEP_TIMEOUT_MS);

    assertThat(closer.isAlive())
        .as(
            "close() must not wait for an eviction task that waits for close()'s own segment"
                + " locks; threads:%n%s",
            dumpOf(closer))
        .isFalse();
    assertThat(closeFailure.get()).isNull();
    assertThat(nodeStore.isClosed()).isTrue();
    assertThat(expiryExecutor.isTerminated()).isTrue();
  }

  private static boolean awaitTrue(BooleanSupplier condition) {
    long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(STEP_TIMEOUT_MS);
    while (System.nanoTime() < deadline) {
      if (condition.getAsBoolean()) {
        return true;
      }
      LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
    }
    return condition.getAsBoolean();
  }

  private static String dumpOf(Thread closer) {
    StringBuilder dump = new StringBuilder();
    for (ThreadInfo info : ManagementFactory.getThreadMXBean().dumpAllThreads(true, false)) {
      if (info.getThreadId() == closer.threadId() || info.getThreadName().startsWith("pool-")) {
        dump.append(info);
      }
    }
    return dump.toString();
  }

  @SuppressWarnings("unchecked")
  private static <T> T field(Object owner, String name) throws ReflectiveOperationException {
    Field field = owner.getClass().getDeclaredField(name);
    field.setAccessible(true);
    return (T) field.get(owner);
  }
}
