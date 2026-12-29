package im.redpanda.mailbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.ByteString;
import im.redpanda.mailbox.OutboundHandleStore.HandleRecord;
import im.redpanda.outbound.v1.MailItem;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mapdb.DB;
import org.mapdb.DBMaker;
import org.mapdb.Serializer;

/** The store while a commit of its file takes long: the commit is held up by a latch. */
class OutboundStoreSlowDiskTest {

  private static final OhId OH_A = OhId.fromHex("aa".repeat(OhId.GARLIC_BYTES));
  private static final OhId OH_B = OhId.fromHex("bb".repeat(OhId.GARLIC_BYTES));
  private static final long WAIT_SECONDS = 3;

  /** For what needs a real commit; only guards against hanging. */
  private static final long GUARD_SECONDS = 20;

  @TempDir Path dir;

  private final Gate gate = new Gate();
  private final ExecutorService pool = Executors.newCachedThreadPool();
  private OutboundStore store;

  /** Runs the commits of a store; counts them, holds them up while closed, or fails one. */
  private static final class Gate implements Consumer<Runnable> {
    private final AtomicBoolean hold = new AtomicBoolean();
    final CountDownLatch held = new CountDownLatch(1);
    private final CountDownLatch release = new CountDownLatch(1);
    final AtomicInteger commits = new AtomicInteger();
    final AtomicBoolean failNext = new AtomicBoolean();

    @Override
    public void accept(Runnable commit) {
      if (hold.get()) {
        held.countDown();
        try {
          release.await(20, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }
      commits.incrementAndGet();
      if (failNext.compareAndSet(true, false)) {
        throw new IllegalStateException("disk full");
      }
      commit.run();
    }

    void close() {
      hold.set(true);
    }

    void open() {
      hold.set(false);
      release.countDown();
    }
  }

  private static MailItem msg(String payload) {
    return MailItem.newBuilder().setPayload(ByteString.copyFromUtf8(payload)).build();
  }

  private static HandleRecord handle() {
    return new HandleRecord(new byte[32], 1L, Long.MAX_VALUE);
  }

  /** A store with two mailboxes, and a deposit into the first whose commit hangs. */
  private Future<?> hangingDeposit() throws Exception {
    store = OutboundStore.fileBacked(dir.resolve("o.mapdb").toString(), gate);
    store.handles().put(OH_A, handle());
    store.handles().put(OH_B, handle());
    store.mailbox().addMessage(OH_B, msg("b"));
    gate.close();
    Future<?> deposit = pool.submit(() -> store.mailbox().addMessage(OH_A, msg("a")));
    assertThat(gate.held.await(WAIT_SECONDS, TimeUnit.SECONDS)).isTrue();
    return deposit;
  }

  @AfterEach
  void closeStore() {
    gate.open();
    pool.shutdown();
    if (store != null) {
      store.close();
    }
  }

  @Test
  void fetchOfAnotherMailboxDoesNotWaitForACommit() throws Exception {
    hangingDeposit();

    Future<Integer> fetch = pool.submit(() -> store.mailbox().fetchMessages(OH_B, 10).size());

    assertThat(fetch.get(WAIT_SECONDS, TimeUnit.SECONDS)).isEqualTo(1);
  }

  @Test
  void handleLookupDoesNotWaitForACommit() throws Exception {
    hangingDeposit();

    Future<HandleRecord> lookup = pool.submit(() -> store.handles().get(OH_B));

    assertThat(lookup.get(WAIT_SECONDS, TimeUnit.SECONDS)).isNotNull();
  }

  @Test
  void depositElsewhereGetsItsPlaceWhileACommitHangs() throws Exception {
    Future<?> first = hangingDeposit();

    Future<?> second = pool.submit(() -> store.mailbox().addMessage(OH_B, msg("b2")));
    Future<Long> assigned =
        pool.submit(
            () -> {
              while (store.mailbox().lastAssignedSeq(OH_B) < 2) {
                Thread.onSpinWait();
              }
              return store.mailbox().lastAssignedSeq(OH_B);
            });

    assertThat(assigned.get(WAIT_SECONDS, TimeUnit.SECONDS)).isEqualTo(2L);
    assertThat(first.isDone()).isFalse();
    assertThat(second.isDone()).isFalse();
    gate.open();
    second.get(GUARD_SECONDS, TimeUnit.SECONDS);
  }

  @Test
  void depositsArrivingDuringACommitShareTheNextOne() throws Exception {
    Future<?> first = hangingDeposit();
    int before = gate.commits.get();

    List<Future<?>> more = new ArrayList<>();
    for (int i = 0; i < 3; i++) {
      more.add(pool.submit(() -> store.mailbox().addMessage(OH_B, msg("more"))));
    }
    await(() -> store.mailbox().lastAssignedSeq(OH_B) == 4);
    assertThat(more).noneMatch(Future::isDone);
    gate.open();

    first.get(GUARD_SECONDS, TimeUnit.SECONDS);
    for (Future<?> deposit : more) {
      deposit.get(GUARD_SECONDS, TimeUnit.SECONDS);
    }
    assertThat(gate.commits.get() - before).isEqualTo(2);
  }

  @Test
  void anEntryIsHandedOutOnlyOnceItIsCommitted() throws Exception {
    Future<?> deposit = hangingDeposit();

    assertThat(store.mailbox().fetchMessages(OH_A, 10)).isEmpty();
    assertThat(deposit.isDone()).isFalse();
    gate.open();
    deposit.get(GUARD_SECONDS, TimeUnit.SECONDS);

    assertThat(store.mailbox().fetchMessages(OH_A, 10)).hasSize(1);
  }

  @Test
  void anEntryWithinTheReservationIsHandedOutBeforeItIsCommitted() throws Exception {
    hangingDeposit();
    for (int i = 0; i < 100; i++) {
      addWithoutWaiting(OH_B, "early" + i);
    }

    assertThat(store.mailbox().fetchMessages(OH_B, 500))
        .extracting(MailItem::getSequenceId)
        .hasSize(101)
        .endsWith(101L);

    // the process ends here
    Path copy = copyOfTheFile();
    long reserved = storedCounter(copy, OH_B);
    // an older version goes on above the stored number
    assertThat(reserved).isGreaterThanOrEqualTo(101);
    OutboundStore crashed = OutboundStore.fileBacked(copy.toString());
    try {
      assertThat(crashed.mailbox().lastAssignedSeq(OH_B)).isEqualTo(reserved);
      assertThat(crashed.mailbox().fetchMessages(OH_B, 10, 101)).isEmpty();
      crashed.mailbox().addMessage(OH_B, msg("sent again"));
      assertThat(crashed.mailbox().fetchMessages(OH_B, 10, 101))
          .extracting(MailItem::getSequenceId)
          .containsExactly(reserved + 1);
    } finally {
      crashed.close();
    }
  }

  @Test
  void numbersHandedOutAreNotUsedAgainAfterAFailedCommit() throws Exception {
    hangingDeposit();
    CompletableFuture<Void> lost = addWithoutWaiting(OH_B, "lost");
    long handedOut = store.mailbox().fetchMessages(OH_B, 10).get(1).getSequenceId();

    gate.failNext.set(true);
    gate.open();

    assertThatThrownBy(() -> lost.get(GUARD_SECONDS, TimeUnit.SECONDS))
        .hasRootCauseMessage("disk full");
    assertThat(store.mailbox().fetchMessages(OH_B, 10, handedOut)).isEmpty();
    store.mailbox().addMessage(OH_B, msg("sent again"));
    assertThat(store.mailbox().fetchMessages(OH_B, 10, handedOut))
        .singleElement()
        .satisfies(item -> assertThat(item.getSequenceId()).isGreaterThan(handedOut));
  }

  @Test
  void numbersBeyondTheReservationWaitForTheCommit() throws Exception {
    hangingDeposit();
    long last = 0;
    CompletableFuture<Void> durable = null;
    for (int i = 0; i < 1100; i++) {
      durable = addWithoutWaiting(OH_B, "n" + i);
      List<MailItem> visible = store.mailbox().fetchMessages(OH_B, 10, last);
      if (!visible.isEmpty()) {
        last = visible.get(visible.size() - 1).getSequenceId();
        store.mailbox().deleteUpToLater(OH_B, last);
      }
    }

    // the one committed item reserved up to here
    assertThat(last).isEqualTo(1 + OutboundMailboxStore.RESERVED_NUMBERS);
    assertThat(store.mailbox().lastAssignedSeq(OH_B)).isEqualTo(1101);
    gate.open();
    durable.get(GUARD_SECONDS, TimeUnit.SECONDS);
    assertThat(store.mailbox().fetchMessages(OH_B, 500, last)).hasSize(100);
  }

  @Test
  void aCommittedReservationReleasesWhatWasHeldBack() throws Exception {
    Semaphore commits = new Semaphore(100);
    store =
        OutboundStore.fileBacked(
            dir.resolve("o.mapdb").toString(),
            commit -> {
              acquire(commits);
              commit.run();
            });
    store.handles().put(OH_A, handle());
    commits.drainPermits();
    // a new mailbox: nothing is reserved, so neither of these is handed out
    CompletableFuture<Void> first = addWithoutWaiting(OH_A, "1");
    await(commits::hasQueuedThreads);
    CompletableFuture<Void> second = addWithoutWaiting(OH_A, "2");
    assertThat(store.mailbox().fetchMessages(OH_A, 10)).isEmpty();

    commits.release();
    first.get(GUARD_SECONDS, TimeUnit.SECONDS);
    // the reservation is committed now, the second item is not
    CompletableFuture<Void> third = addWithoutWaiting(OH_A, "3");

    assertThat(store.mailbox().fetchMessages(OH_A, 10))
        .extracting(MailItem::getSequenceId)
        .containsExactly(1L, 2L, 3L);
    assertThat(second).isNotDone();
    commits.release(100);
    third.get(GUARD_SECONDS, TimeUnit.SECONDS);
    assertThat(second).isDone();
    assertThat(store.mailbox().fetchMessages(OH_A, 10)).hasSize(3);
  }

  private CompletableFuture<Void> addWithoutWaiting(OhId id, String payload) {
    return store.txLater(() -> store.mailbox().addMessage(id, msg(payload))).durable();
  }

  private static void acquire(Semaphore semaphore) {
    try {
      assertThat(semaphore.tryAcquire(GUARD_SECONDS, TimeUnit.SECONDS)).isTrue();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  /** The file as it is now, as after the end of the process. */
  private Path copyOfTheFile() throws IOException {
    Path copy = Files.createDirectory(dir.resolve("copy"));
    try (Stream<Path> files = Files.list(dir)) {
      for (Path file : files.filter(Files::isRegularFile).toList()) {
        Files.copy(file, copy.resolve(file.getFileName()));
      }
    }
    return copy.resolve("o.mapdb");
  }

  private static long storedCounter(Path file, OhId id) throws IOException {
    Path read = Files.createDirectory(file.resolveSibling("raw"));
    try (Stream<Path> files = Files.list(file.getParent())) {
      for (Path source : files.filter(Files::isRegularFile).toList()) {
        Files.copy(source, read.resolve(source.getFileName()));
      }
    }
    DB raw = DBMaker.fileDB(read.resolve("o.mapdb").toString()).transactionEnable().make();
    try {
      return raw.hashMap("seqCountersV1", Serializer.STRING, Serializer.LONG)
          .createOrOpen()
          .get(id.toHex());
    } finally {
      raw.close();
    }
  }

  @Test
  void ownDeletionsAreGoneBeforeTheyAreCommitted() throws Exception {
    hangingDeposit();

    pool.submit(() -> store.mailbox().deleteUpTo(OH_B, 1));

    await(() -> store.mailbox().usedBytes(OH_B) == 0);
    assertThat(store.mailbox().fetchMessages(OH_B, 10)).isEmpty();
  }

  @Test
  void aFailedCommitFailsEveryWaitingCallerAndTheStoreGoesOn() throws Exception {
    Future<?> first = hangingDeposit();
    Future<?> second = pool.submit(() -> store.mailbox().addMessage(OH_B, msg("lost")));
    await(() -> store.mailbox().lastAssignedSeq(OH_B) == 2);

    gate.failNext.set(true);
    gate.open();

    for (Future<?> deposit : List.of(first, second)) {
      assertThatThrownBy(() -> deposit.get(GUARD_SECONDS, TimeUnit.SECONDS))
          .hasRootCauseMessage("disk full");
    }
    assertThat(store.mailbox().lastAssignedSeq(OH_A)).isZero();
    // the end of the reservation
    assertThat(store.mailbox().lastAssignedSeq(OH_B)).isEqualTo(1001);
    store.mailbox().addMessage(OH_A, msg("again"));
    assertThat(store.mailbox().fetchMessages(OH_A, 10))
        .extracting(item -> item.getPayload().toStringUtf8())
        .containsExactly("again");
    assertThat(store.mailbox().fetchMessages(OH_B, 10)).hasSize(1);
  }

  @Test
  void aThrowingOperationTakesBackItsOwnChangesOnly() throws Exception {
    Future<?> first = hangingDeposit();

    Runnable failing =
        () -> {
          store.mailbox().addMessage(OH_A, msg("dropped"));
          store.removeHandle(OH_B);
          throw new IllegalStateException("boom");
        };
    assertThatThrownBy(() -> store.tx(failing)).hasMessage("boom");

    assertThat(store.handles().get(OH_B)).isNotNull();
    assertThat(store.handles().count()).isEqualTo(2);
    assertThat(store.mailbox().lastAssignedSeq(OH_A)).isEqualTo(1);
    assertThat(store.mailbox().fetchMessages(OH_B, 10)).hasSize(1);
    gate.open();
    first.get(GUARD_SECONDS, TimeUnit.SECONDS);
    store.close();
    store = OutboundStore.fileBacked(dir.resolve("o.mapdb").toString());
    assertThat(store.handles().count()).isEqualTo(2);
    assertThat(store.mailbox().fetchMessages(OH_A, 10))
        .extracting(item -> item.getPayload().toStringUtf8())
        .containsExactly("a");
    assertThat(store.mailbox().fetchMessages(OH_B, 10)).hasSize(1);
  }

  @Test
  void aCrashDuringACommitLeavesTheLastCommittedState() throws Exception {
    hangingDeposit();
    pool.submit(() -> store.removeHandle(OH_B));
    await(() -> store.handles().get(OH_B) == null);

    Path copy = Files.createDirectory(dir.resolve("copy"));
    try (Stream<Path> files = Files.list(dir)) {
      for (Path file : files.filter(Files::isRegularFile).toList()) {
        Files.copy(file, copy.resolve(file.getFileName()));
      }
    }

    OutboundStore crashed = OutboundStore.fileBacked(copy.resolve("o.mapdb").toString());
    try {
      assertThat(crashed.handles().count()).isEqualTo(2);
      assertThat(crashed.mailbox().fetchMessages(OH_B, 10)).hasSize(1);
      assertThat(crashed.mailbox().fetchMessages(OH_A, 10)).isEmpty();
      assertThat(crashed.mailbox().lastAssignedSeq(OH_A)).isZero();
    } finally {
      crashed.close();
    }
  }

  @Test
  void closingWritesWhatIsPendingAndAcceptsNothingMore() throws Exception {
    Future<?> deposit = hangingDeposit();

    Future<?> closing = pool.submit(store::close);
    Future<?> refused =
        pool.submit(
            () -> {
              while (store.mailbox().addMessage(OH_B, msg("late"))
                  != OutboundMailboxStore.AddResult.REJECTED_BUSY) {
                Thread.onSpinWait();
              }
            });
    // a deposit that got in before the close waits for the commit like the first one
    await(() -> store.refusesWrites());
    assertThat(closing.isDone()).isFalse();
    gate.open();
    closing.get(GUARD_SECONDS, TimeUnit.SECONDS);
    deposit.get(GUARD_SECONDS, TimeUnit.SECONDS);
    refused.cancel(true);

    store = OutboundStore.fileBacked(dir.resolve("o.mapdb").toString());
    assertThat(store.mailbox().fetchMessages(OH_A, 10)).hasSize(1);
  }

  @Test
  void aCloseWithADeadlineDoesNotWaitForTheDisk() throws Exception {
    hangingDeposit();

    Future<?> closing = pool.submit(() -> store.closeBy(System.nanoTime() + 50_000_000L));

    closing.get(WAIT_SECONDS, TimeUnit.SECONDS);
  }

  @Test
  void tooMuchPendingIsRefusedWithoutStoringAnything() throws Exception {
    hangingDeposit();
    MailItem big =
        MailItem.newBuilder().setPayload(ByteString.copyFrom(new byte[60 * 1024])).build();

    OutboundMailboxStore.AddResult result = OutboundMailboxStore.AddResult.ADDED;
    int box = 0;
    int accepted = 0;
    OhId id = null;
    while (result == OutboundMailboxStore.AddResult.ADDED && accepted < 1000) {
      if (accepted % 60 == 0) {
        id = OhId.fromHex(String.format("%02x", ++box).repeat(OhId.GARLIC_BYTES));
      }
      OhId target = id;
      result = store.txLater(() -> store.mailbox().addMessage(target, big)).value();
      accepted++;
    }

    assertThat(result).isEqualTo(OutboundMailboxStore.AddResult.REJECTED_BUSY);
    assertThat(accepted * 60L * 1024).isBetween(16L << 20, 17L << 20);
    assertThat(store.handles().putWithinCap(id, handle(), 100))
        .isEqualTo(OutboundHandleStore.PutOutcome.REFUSED_BUSY);
    assertThat(store.handles().get(id)).isNull();
  }

  @Test
  void evictedMailboxesAreReadAgainFromTheFile() {
    store = OutboundStore.fileBacked(dir.resolve("o.mapdb").toString(), Runnable::run, 20);
    for (int i = 0; i < 3; i++) {
      store.mailbox().addMessage(OH_A, msg("a" + i + "-".repeat(20)));
      store.mailbox().addMessage(OH_B, msg("b" + i + "-".repeat(20)));
    }

    for (int i = 0; i < 2; i++) {
      assertThat(store.mailbox().fetchMessages(OH_A, 10)).hasSize(3 - i);
      assertThat(store.mailbox().fetchMessages(OH_B, 10)).hasSize(3);
      store.mailbox().deleteUpTo(OH_A, i + 1);
    }
    assertThat(store.mailbox().fetchMessages(OH_A, 10))
        .extracting(MailItem::getSequenceId)
        .containsExactly(3L);
  }

  @Test
  void aFailedRemovalOfUnreadableEntriesDoesNotFailTheFetch() {
    String path = dir.resolve("o.mapdb").toString();
    DB raw = DBMaker.fileDB(path).transactionEnable().make();
    raw.treeMap("mailboxItemsV2", Serializer.STRING, Serializer.BYTE_ARRAY)
        .createOrOpen()
        .put(OH_A.toHex() + ":" + String.format("%019d", 1), new byte[] {0x0a, 0x7f});
    raw.commit();
    raw.close();
    store = OutboundStore.fileBacked(path, gate);
    gate.failNext.set(true);

    assertThat(store.mailbox().fetchMessages(OH_A, 10)).isEmpty();
  }

  @Test
  void countersMatchTheFileAfterTwoThreadsWorkedOnIt() throws Exception {
    String path = dir.resolve("o.mapdb").toString();
    store = OutboundStore.fileBacked(path, Runnable::run, 300);
    OhId[] ids = {OH_A, OH_B};
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
    List<Future<?>> workers = new ArrayList<>();
    for (int w = 0; w < 2; w++) {
      Random random = new Random(w);
      workers.add(
          pool.submit(
              () -> {
                for (int i = 0; i < 400 && System.nanoTime() < end; i++) {
                  OhId id = ids[random.nextInt(2)];
                  switch (random.nextInt(8)) {
                    case 0 ->
                        store.mailbox().deleteUpTo(id, store.mailbox().lastAssignedSeq(id) / 2);
                    case 1 -> store.mailbox().fetchMessages(id, 100);
                    case 2 -> store.removeHandle(id);
                    default -> store.mailbox().addMessage(id, msg("x".repeat(random.nextInt(90))));
                  }
                }
              }));
    }
    for (Future<?> worker : workers) {
      worker.get(20, TimeUnit.SECONDS);
    }
    List<List<MailItem>> items = new ArrayList<>();
    List<Long> counters = new ArrayList<>();
    for (OhId id : ids) {
      items.add(store.mailbox().fetchMessages(id, 500));
      counters.add(store.mailbox().usedBytes(id));
      counters.add(store.mailbox().lastAssignedSeq(id));
    }
    store.close();

    store = OutboundStore.fileBacked(path);
    for (int i = 0; i < 2; i++) {
      assertThat(store.mailbox().fetchMessages(ids[i], 500)).isEqualTo(items.get(i));
      assertThat(store.mailbox().usedBytes(ids[i])).isEqualTo(counters.get(2 * i));
      assertThat(store.mailbox().lastAssignedSeq(ids[i]))
          .isGreaterThanOrEqualTo(counters.get(2 * i + 1));
      assertThat(items.get(i).stream().mapToInt(MailItem::getSerializedSize).sum())
          .isEqualTo(counters.get(2 * i).intValue());
    }
  }

  @Test
  void aMailboxIsReadOnceForAllFetchesThatWaitForIt() throws Exception {
    OhId third = OhId.fromHex("cc".repeat(OhId.GARLIC_BYTES));
    reopenedWith(OH_A, OH_B, third);
    CountDownLatch release = new CountDownLatch(1);
    List<String> reads = new CopyOnWriteArrayList<>();
    store.mailbox().beforeRead =
        ohKey -> {
          reads.add(ohKey);
          awaitLatch(release);
        };

    List<Future<Integer>> fetches = new ArrayList<>();
    for (int i = 0; i < 8; i++) {
      fetches.add(pool.submit(() -> store.mailbox().fetchMessages(OH_A, 10).size()));
    }
    await(() -> store.mailbox().waitingFor(OH_A) == 8);
    fetches.add(pool.submit(() -> store.mailbox().fetchMessages(OH_B, 10).size()));
    await(() -> reads.size() == 2);
    fetches.add(pool.submit(() -> store.mailbox().fetchMessages(third, 10).size()));
    await(() -> store.mailbox().queuedReads() == 1);
    assertThat(reads).containsExactly(OH_A.toHex(), OH_B.toHex());
    release.countDown();

    for (Future<Integer> fetch : fetches) {
      assertThat(fetch.get(GUARD_SECONDS, TimeUnit.SECONDS)).isEqualTo(1);
    }
    assertThat(reads).containsExactly(OH_A.toHex(), OH_B.toHex(), third.toHex());
  }

  @Test
  void aCloseWithADeadlineDoesNotWaitForARead() throws Exception {
    reopenedWith(OH_A);
    CountDownLatch reading = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    store.mailbox().beforeRead =
        ohKey -> {
          reading.countDown();
          awaitLatch(release);
        };
    Future<Integer> fetch = pool.submit(() -> store.mailbox().fetchMessages(OH_A, 10).size());
    assertThat(reading.await(WAIT_SECONDS, TimeUnit.SECONDS)).isTrue();

    Future<?> closing = pool.submit(() -> store.closeBy(System.nanoTime() + 50_000_000L));

    closing.get(WAIT_SECONDS, TimeUnit.SECONDS);
    release.countDown();
    assertThat(fetch.get(GUARD_SECONDS, TimeUnit.SECONDS)).isEqualTo(1);
  }

  @Test
  void aClosedStoreRefusesWithoutThrowing() {
    reopenedWith(OH_A, OH_B);
    assertThat(store.mailbox().fetchMessages(OH_B, 10)).hasSize(1);
    store.close();

    assertThat(store.mailbox().fetchMessages(OH_A, 10)).isEmpty();
    assertThat(store.mailbox().deleteUpTo(OH_A, 1)).isFalse();
    assertThat(store.mailbox().deleteUpTo(OH_B, 1)).isFalse();
    assertThat(store.removeHandle(OH_B)).isFalse();
    assertThat(store.cleanupExpiredHandles(Long.MAX_VALUE)).isZero();
    store.handles().put(OH_A, handle());
    assertThat(store.mailbox().addMessage(OH_A, msg("late")))
        .isEqualTo(OutboundMailboxStore.AddResult.REJECTED_BUSY);
    assertThat(store.handles().putWithinCap(OH_A, handle(), 10))
        .isEqualTo(OutboundHandleStore.PutOutcome.REFUSED_BUSY);
  }

  @Test
  void aDepositRefusedAsBusySetsTheOverflowFlag() throws Exception {
    hangingDeposit();
    store.closeBy(System.nanoTime());

    store.mailbox().addMessage(OH_B, msg("late"));

    assertThat(store.mailbox().checkAndClearOverflow(OH_B)).isTrue();
  }

  @Test
  void theWriterSurvivesAFailureWhileItFailsABatch() throws Exception {
    ReentrantLock lock = new ReentrantLock();
    IllegalStateException failure = new IllegalStateException("disk full");
    AtomicBoolean fail = new AtomicBoolean(true);
    // recovering throws the failure itself, which cannot be attached to itself
    StoreWriter writer =
        new StoreWriter(
            lock,
            () -> {
              if (fail.get()) {
                throw failure;
              }
            },
            () -> {
              if (fail.getAndSet(false)) {
                throw failure;
              }
            });
    StoreWriter.Change change = new StoreWriter.Change(() -> {}, () -> {}, 0);
    CompletableFuture<Void> lost = submit(writer, lock, change);
    assertThatThrownBy(() -> lost.get(GUARD_SECONDS, TimeUnit.SECONDS)).hasCause(failure);

    submit(writer, lock, change).get(GUARD_SECONDS, TimeUnit.SECONDS);

    assertThat(writer.close(TimeUnit.SECONDS.toNanos(GUARD_SECONDS))).isTrue();
  }

  private static CompletableFuture<Void> submit(
      StoreWriter writer, ReentrantLock lock, StoreWriter.Change change) {
    lock.lock();
    try {
      return writer.submit(List.of(change));
    } finally {
      lock.unlock();
    }
  }

  /** A store just opened, so that no mailbox is in memory, with one entry in each of these. */
  private void reopenedWith(OhId... ids) {
    String path = dir.resolve("o.mapdb").toString();
    store = OutboundStore.fileBacked(path);
    for (OhId id : ids) {
      store.handles().put(id, handle());
      store.mailbox().addMessage(id, msg("x"));
    }
    store.close();
    store = OutboundStore.fileBacked(path);
  }

  private static void awaitLatch(CountDownLatch latch) {
    try {
      latch.await(GUARD_SECONDS, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  private static void await(BooleanSupplier condition) throws InterruptedException {
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(GUARD_SECONDS);
    while (!condition.getAsBoolean()) {
      assertThat(System.nanoTime()).isLessThan(end);
      Thread.sleep(1);
    }
  }
}
