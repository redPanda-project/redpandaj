package im.redpanda.mailbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.assumeFalse;

import com.google.protobuf.ByteString;
import im.redpanda.identity.KademliaId;
import im.redpanda.mailbox.OutboundHandleStore.HandleRecord;
import im.redpanda.mailbox.OutboundHandleStore.PutOutcome;
import im.redpanda.outbound.v1.MailItem;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermission;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mapdb.DB;
import org.mapdb.DBException;
import org.mapdb.DBMaker;
import org.mapdb.DataInput2;
import org.mapdb.DataOutput2;
import org.mapdb.Serializer;
import org.mapdb.serializer.SerializerByteArray;

/** Values of the store file that cannot be read. */
class OutboundStoreDamagedValueTest {

  private static final KademliaId NODE_ID = new KademliaId();

  private static final OhId OH_A = OhId.fromHex("aa".repeat(OhId.GARLIC_BYTES));
  private static final OhId OH_B = OhId.fromHex("bb".repeat(OhId.GARLIC_BYTES));

  /** A record whose fields a newer version renamed. */
  private static final byte[] NEWER_FORM =
      "{\"authKeys\":[\"AAAA\"],\"createdAtMs\":1,\"expiresAtMs\":2}"
          .getBytes(StandardCharsets.UTF_8);

  /** Writes a length that is longer than what follows, so reading the bytes fails. */
  private static final Serializer<byte[]> WRONG_LENGTH =
      new Serializer<>() {
        @Override
        public void serialize(DataOutput2 out, byte[] value) throws IOException {
          out.packInt(1_000_000);
          out.write(value);
        }

        @Override
        public byte[] deserialize(DataInput2 in, int available) throws IOException {
          return Serializer.BYTE_ARRAY.deserialize(in, available);
        }
      };

  /** As {@link #WRONG_LENGTH} for the values of a tree node, which are read all at once. */
  private static final class WrongLengthInNode extends SerializerByteArray {
    @Override
    public void valueArraySerialize(DataOutput2 out, Object values) throws IOException {
      byte[][] array = (byte[][]) values;
      out.packInt(array.length);
      for (byte[] value : array) {
        out.packInt(1_000_000);
        out.write(value);
      }
    }
  }

  @TempDir Path dir;

  private final AtomicBoolean failCommit = new AtomicBoolean();
  private OutboundStore store;

  @AfterEach
  void closeStore() {
    if (store != null) {
      store.close();
    }
  }

  @Test
  void aRecordThatIsNotJsonCountsAsNotThereAndKeepsItsMailbox() {
    damagedRecordKeepsItsMailbox(Serializer.BYTE_ARRAY, "garbage".getBytes());
  }

  @Test
  void aRecordDamagedBelowTheSerializerCountsAsNotThereAndKeepsItsMailbox() {
    damagedRecordKeepsItsMailbox(WRONG_LENGTH, new byte[3]);
  }

  private void damagedRecordKeepsItsMailbox(Serializer<byte[]> serializer, byte[] bytes) {
    seed();
    putRecord(serializer, OH_A, bytes);
    open();

    assertNotThere();
    // the same after a failed commit has had everything read again
    failOneCommit();
    assertNotThere();

    assertThat(store.cleanupExpiredHandles(Long.MAX_VALUE - 1)).isZero();
    assertThat(store.removeHandle(OH_A)).isFalse();
    store.close();
    open();
    assertThat(store.handles().unreadableCount()).isEqualTo(1);
    assertThat(store.mailbox().lastAssignedSeq(OH_A)).isEqualTo(1001);

    // the cap counts what can be read only: B is the one handle
    assertThat(store.handles().putWithinCap(OH_A, handle(), 1)).isEqualTo(PutOutcome.REFUSED_CAP);
    assertThat(store.handles().putWithinCap(OH_A, handle(), 2)).isEqualTo(PutOutcome.CREATED);
    assertThat(store.handles().unreadableCount()).isZero();
    assertThat(store.handles().count()).isEqualTo(2);
    store.mailbox().addMessage(OH_A, msg("3"));
    store.close();
    open();
    assertThat(store.mailbox().fetchMessages(OH_A, 10))
        .extracting(MailItem::getSequenceId)
        .containsExactly(1L, 2L, 1002L);
    assertThat(store.mailbox().fetchMessages(OH_B, 10)).hasSize(1);
  }

  private void assertNotThere() {
    assertThat(store.handles().get(OH_A)).isNull();
    assertThat(store.handles().listActiveOhIds(5, false, NODE_ID)).containsExactly(OH_B);
    assertThat(store.handles().count()).isEqualTo(1);
    assertThat(store.handles().unreadableCount()).isEqualTo(1);
    assertThat(store.handles().get(OH_B)).isNotNull();
  }

  @Test
  void aRecordOfANewerFormIsLeftAsItIs() {
    seed();
    putRecord(Serializer.BYTE_ARRAY, OH_A, NEWER_FORM);
    open();

    store.cleanupExpiredHandles(Long.MAX_VALUE - 1);
    store.removeHandle(OH_A);
    store.close();

    DB raw = raw();
    assertThat(
            raw.hashMap("handlesV2", Serializer.STRING, Serializer.BYTE_ARRAY)
                .open()
                .get(OH_A.toHex()))
        .isEqualTo(NEWER_FORM);
    assertThat(raw.treeMap("mailboxItemsV2", Serializer.STRING, Serializer.BYTE_ARRAY).open())
        .hasSize(3);
    raw.close();
  }

  @Test
  void aDamagedSequenceCounterFailsNeitherTheOpenNorADeposit() {
    damageCounter(OH_A);
    open();
    store.handles().put(OH_A, handle());
    store.handles().put(OH_B, handle());

    assertThat(store.mailbox().addMessage(OH_A, msg("1")))
        .isEqualTo(OutboundMailboxStore.AddResult.ADDED);
    assertThat(store.mailbox().addMessage(OH_B, msg("1")))
        .isEqualTo(OutboundMailboxStore.AddResult.ADDED);
    long assigned = store.mailbox().lastAssignedSeq(OH_A);
    store.close();
    open();
    assertThat(store.mailbox().lastAssignedSeq(OH_A)).isGreaterThanOrEqualTo(assigned);
    assertThat(store.removeHandle(OH_A)).isTrue();
    assertThat(store.handles().count()).isEqualTo(1);
  }

  @Test
  void newMailStaysAboveTheOldCursorWithADamagedCounter() {
    damageCounter(OH_A);
    open();
    store.handles().put(OH_A, handle());
    store.mailbox().addMessage(OH_A, msg("1"));
    long cursor = store.mailbox().fetchMessages(OH_A, 10).get(0).getSequenceId();
    store.mailbox().deleteUpTo(OH_A, cursor);
    store.close();

    reopenLaterThan(cursor);

    assertThreeNewItemsAfter(cursor);
  }

  @Test
  void aDamagedCounterWithoutItemsStartsAboveAnyEarlierNumber() {
    damageCounter(OH_A);
    open();
    store.handles().put(OH_A, handle());

    // the cursor of a client that has had 500 items before the damage
    assertThat(store.mailbox().lastAssignedSeq(OH_A)).isGreaterThan(500);
    assertThreeNewItemsAfter(500);
  }

  private void assertThreeNewItemsAfter(long cursor) {
    for (String payload : new String[] {"2", "3", "4"}) {
      store.mailbox().addMessage(OH_A, msg(payload));
    }
    assertThat(store.mailbox().lastAssignedSeq(OH_A)).isGreaterThan(cursor);
    assertThat(store.mailbox().fetchMessages(OH_A, 10, cursor)).hasSize(3);
  }

  /** The numbers follow the clock, so it has to have passed the cursor, as after any restart. */
  private void reopenLaterThan(long cursor) {
    while (System.currentTimeMillis() <= cursor) {
      Thread.onSpinWait();
    }
    open();
  }

  @Test
  void aCounterThatWasReplacedFailsItsWritesAgain() {
    store = OutboundStore.inMemory();
    AtomicBoolean failWrite = new AtomicBoolean();
    Map<String, Long> counters =
        new HashMap<>() {
          @Override
          public Long get(Object key) {
            throw new UncheckedIOException(new IOException("read error"));
          }

          @Override
          public Long put(String key, Long value) {
            if (failWrite.get()) {
              throw new IllegalStateException("write error");
            }
            return super.put(key, value);
          }
        };
    counters.putAll(Map.of(OH_A.toHex(), 1L));
    OutboundMailboxStore mailbox = new OutboundMailboxStore(store, new TreeMap<>(), counters);

    mailbox.addMessage(OH_A, msg("1"));
    failWrite.set(true);
    // the next write is due once fewer than half of the reserved numbers are left
    for (int i = 0; i < OutboundMailboxStore.RESERVED_NUMBERS / 2; i++) {
      mailbox.deleteUpTo(OH_A, Long.MAX_VALUE);
      mailbox.addMessage(OH_A, msg("more"));
    }
    mailbox.deleteUpTo(OH_A, Long.MAX_VALUE);

    assertThatThrownBy(() -> mailbox.addMessage(OH_A, msg("2"))).hasMessage("write error");
  }

  @Test
  void aSecondDepositInTheBatchThatReplacedTheCounterFailsIfItsWriteFails() {
    store = OutboundStore.inMemory();
    AtomicInteger puts = new AtomicInteger();
    Map<String, Long> counters =
        new HashMap<>() {
          @Override
          public Long get(Object key) {
            return null;
          }

          @Override
          public Long put(String key, Long value) {
            if (puts.incrementAndGet() == 3) {
              throw new IllegalStateException("write error");
            }
            return super.put(key, value);
          }
        };
    counters.put(OH_A.toHex(), 1L);
    OutboundMailboxStore mailbox = new OutboundMailboxStore(store, new TreeMap<>(), counters);

    assertThatThrownBy(
            () ->
                store.tx(
                    () -> {
                      mailbox.addMessage(OH_A, msg("1"));
                      mailbox.addMessage(OH_A, msg("2"));
                    }))
        .hasMessage("write error");
  }

  @Test
  void aCounterReadAsNullCountsAsUnreadable() {
    store = OutboundStore.inMemory();
    Map<String, Long> counters =
        new HashMap<>() {
          @Override
          public Long get(Object key) {
            return null;
          }
        };
    counters.putAll(Map.of(OH_A.toHex(), 1L));

    OutboundMailboxStore mailbox = new OutboundMailboxStore(store, new TreeMap<>(), counters);

    assertThat(mailbox.lastAssignedSeq(OH_A)).isGreaterThan(1);
  }

  @Test
  void aRecordReadAsNullCountsAsUnreadable() {
    store = OutboundStore.inMemory();
    Map<String, HandleRecord> persisted =
        new HashMap<>() {
          @Override
          public HandleRecord get(Object key) {
            return null;
          }
        };
    persisted.putAll(Map.of(OH_A.toHex(), handle()));

    OutboundHandleStore handles = new OutboundHandleStore(store, persisted);

    assertThat(handles.count()).isZero();
    assertThat(handles.unreadableCount()).isEqualTo(1);
  }

  @Test
  void theSecondOfTwoRegistrationsInOneBatchStaysIfTheFirstIsNotWritten() {
    store = OutboundStore.inMemory();
    AtomicBoolean failPut = new AtomicBoolean();
    Map<String, HandleRecord> persisted =
        new HashMap<>() {
          @Override
          public HandleRecord put(String key, HandleRecord value) {
            if (failPut.compareAndSet(true, false)) {
              throw new IllegalStateException("write error");
            }
            return super.put(key, value);
          }
        };
    persisted.put(OH_A.toHex(), OutboundHandleStore.UNREADABLE);
    OutboundHandleStore handles = new OutboundHandleStore(store, persisted);
    HandleRecord second = handle();
    failPut.set(true);

    store.tx(
        () -> {
          handles.putWithinCap(OH_A, handle(), 10);
          handles.putWithinCap(OH_A, second, 10);
        });

    assertThat(handles.get(OH_A)).isSameAs(second);
    assertThat(persisted.get(OH_A.toHex())).isSameAs(second);
    assertThat(handles.unreadableCount()).isZero();
  }

  @Test
  void aWriteThatFailsAfterTheRecordWasReplacedFailsItsBatch() {
    store = OutboundStore.inMemory();
    AtomicInteger puts = new AtomicInteger();
    Map<String, HandleRecord> persisted =
        new HashMap<>() {
          @Override
          public HandleRecord put(String key, HandleRecord value) {
            if (puts.incrementAndGet() == 3) {
              throw new IllegalStateException("write error");
            }
            return super.put(key, value);
          }
        };
    persisted.put(OH_A.toHex(), OutboundHandleStore.UNREADABLE);
    OutboundHandleStore handles = new OutboundHandleStore(store, persisted);

    assertThatThrownBy(
            () ->
                store.tx(
                    () -> {
                      handles.put(OH_A, handle());
                      handles.put(OH_A, handle());
                    }))
        .hasMessage("write error");
  }

  /** Both registrations replace the unreadable record, in two commits, and the second is held. */
  @Test
  void aRevokeWhileASecondRegistrationIsWrittenIsNotUndone() throws Exception {
    seed();
    putRecord(Serializer.BYTE_ARRAY, OH_A, NEWER_FORM);
    Semaphore commits = new Semaphore(0);
    AtomicInteger started = new AtomicInteger();
    store =
        OutboundStore.fileBacked(
            path(),
            commit -> {
              started.incrementAndGet();
              commits.acquireUninterruptibly();
              commit.run();
            });
    try {
      Thread first = Thread.startVirtualThread(() -> store.handles().put(OH_A, handle()));
      awaitTrue(() -> started.get() == 1);
      HandleRecord renewed = handle();
      Thread second = Thread.startVirtualThread(() -> store.handles().put(OH_A, renewed));
      awaitTrue(() -> store.handles().get(OH_A) == renewed);
      commits.release();
      first.join();
      awaitTrue(() -> started.get() == 2);

      AtomicBoolean revoked = new AtomicBoolean();
      Thread revoke = Thread.startVirtualThread(() -> revoked.set(store.removeHandle(OH_A)));
      awaitTrue(() -> store.handles().get(OH_A) == null);
      commits.release();
      second.join();

      assertThat(store.handles().get(OH_A)).isNull();
      commits.release(100);
      revoke.join();
      assertThat(revoked).isTrue();
      assertThat(store.handles().get(OH_A)).isNull();
    } finally {
      commits.release(100);
    }
  }

  private static void awaitTrue(BooleanSupplier condition) throws InterruptedException {
    long deadline = System.nanoTime() + 10_000_000_000L;
    while (!condition.getAsBoolean()) {
      assertThat(System.nanoTime()).isLessThan(deadline);
      Thread.sleep(1);
    }
  }

  @Test
  void aWalkThatFailsLeavesTheHandlesAsTheyWere() {
    store = OutboundStore.inMemory();
    AtomicBoolean failWalk = new AtomicBoolean();
    Map<String, HandleRecord> persisted =
        new HashMap<>() {
          @Override
          public Set<String> keySet() {
            if (failWalk.get()) {
              throw new IllegalStateException("walk failed");
            }
            return super.keySet();
          }
        };
    persisted.put(OH_A.toHex(), handle());
    OutboundHandleStore handles = new OutboundHandleStore(store, persisted);
    failWalk.set(true);

    assertThatThrownBy(handles::reload).hasMessage("walk failed");

    assertThat(handles.get(OH_A)).isNotNull();
  }

  @Test
  void aFileWhoseKeysCannotBeWalkedIsRenamedAndANewOneTakesItsPlace() throws Exception {
    writeUnwalkableFile();
    byte[] damaged = Files.readAllBytes(Path.of(path()));
    Path wal = Path.of(path() + ".wal.7");
    Files.write(wal, new byte[] {1, 2, 3});

    open();

    Path first = backups().get(0);
    assertThat(backups()).containsExactly(first, Path.of(first + ".wal.7"));
    assertThat(Files.readAllBytes(first)).isEqualTo(damaged);
    assertThat(wal).doesNotExist();
    assertThat(store.handles().count()).isZero();
    assertThat(store.handles().putWithinCap(OH_A, handle(), 10)).isEqualTo(PutOutcome.CREATED);
    assertThat(store.mailbox().addMessage(OH_A, msg("new")))
        .isEqualTo(OutboundMailboxStore.AddResult.ADDED);
    store.close();
    open();
    assertThat(store.mailbox().fetchMessages(OH_A, 10)).hasSize(1);
    store.close();

    // damaged once more, now so that it cannot even be opened: the first backup stays as it is
    Files.write(Path.of(path()), "not a database".getBytes(StandardCharsets.UTF_8));
    open();
    assertThat(backups()).hasSize(3);
    assertThat(Files.readAllBytes(first)).isEqualTo(damaged);
  }

  @Test
  void aLockedFileIsLeftAloneAndEverythingIsRefused() throws Exception {
    seed();
    byte[] before = Files.readAllBytes(Path.of(path()));
    try (FileChannel channel = FileChannel.open(Path.of(path()), StandardOpenOption.WRITE);
        FileLock lock = channel.lock()) {
      open();

      assertRefusesEverything();
      assertThat(backups()).isEmpty();
    }
    store.close();
    assertThat(Files.readAllBytes(Path.of(path()))).isEqualTo(before);
  }

  @Test
  void withoutAFileEverythingIsRefused() throws Exception {
    Path notADirectory = Files.createFile(dir.resolve("file"));

    store = OutboundStore.fileBacked(notADirectory.resolve("o.mapdb").toString());

    assertRefusesEverything();
  }

  @Test
  void aFileThatWasSetAsideIsPutBackOverWhatIsLeftOfTheNewOne() throws Exception {
    Path file = Path.of(path());
    Path log = Path.of(path() + ".wal.0");
    Files.writeString(file, "old");
    Files.writeString(log, "old log");
    Path backup = OutboundStore.setAside(file);
    assertThat(file).doesNotExist();
    assertThat(log).doesNotExist();
    Files.writeString(file, "new");
    Files.writeString(log, "new log");
    Files.writeString(Path.of(path() + ".wal.1"), "new log");

    OutboundStore.putBack(file, backup);

    assertThat(file).hasContent("old");
    assertThat(log).hasContent("old log");
    try (Stream<Path> files = Files.list(dir)) {
      assertThat(files).containsExactlyInAnyOrder(file, log);
    }
  }

  @Test
  void onlyWhatSpeaksOfTheContentIsDamage() {
    assertThat(OutboundStore.damaged(new DBException.DataCorruption("x"))).isTrue();
    assertThat(OutboundStore.damaged(new ArrayIndexOutOfBoundsException())).isTrue();
    assertThat(
            OutboundStore.damaged(new DBException.VolumeIOError("x", new java.io.EOFException())))
        .isTrue();
    assertThat(OutboundStore.damaged(new DBException.VolumeIOError("disk full"))).isFalse();
    assertThat(OutboundStore.damaged(new UncheckedIOException(new IOException()))).isFalse();
    assertThat(OutboundStore.damaged(new DBException.Interrupted(new InterruptedException())))
        .isFalse();
    assertThat(OutboundStore.damaged(new DBException.VolumeClosedByInterrupt(new IOException())))
        .isFalse();
    assertThat(OutboundStore.damaged(new IllegalStateException("bad"))).isFalse();
    assertThat(OutboundStore.damaged(new OutOfMemoryError())).isFalse();
    assertThat(OutboundStore.damaged(new DBException.OutOfMemory(new OutOfMemoryError())))
        .isFalse();
    assertThat(OutboundStore.damaged(new AssertionError(new OutOfMemoryError()))).isFalse();
  }

  @Test
  void aFileWithoutPermissionIsLeftAloneAndUsableOnceItHasIt() throws Exception {
    seed();
    Path file = Path.of(path());
    Set<PosixFilePermission> permissions = Files.getPosixFilePermissions(file);
    Files.setPosixFilePermissions(file, Set.of());
    try {
      assumeFalse(Files.isReadable(file), "permissions do not hold back root");

      open();

      assertRefusesEverything();
      assertThat(backups()).isEmpty();
      store.close();
    } finally {
      Files.setPosixFilePermissions(file, permissions);
    }
    open();
    assertThat(store.mailbox().fetchMessages(OH_A, 10)).hasSize(2);
  }

  @Test
  void aFileOfANewerFormatIsLeftAloneAndUsableByWhatCanReadIt() throws Exception {
    seed();
    byte[] readable = Files.readAllBytes(Path.of(path()));
    byte[] newer = readable.clone();
    newer[2]++; // the format version in the file header
    Files.write(Path.of(path()), newer);

    open();

    assertRefusesEverything();
    assertThat(backups()).isEmpty();
    store.close();
    assertThat(Files.readAllBytes(Path.of(path()))).isEqualTo(newer);
    // under a new inode: MapDB keeps the lock of a file it failed to open while the process runs
    Path restored = Files.write(dir.resolve("restored"), readable);
    Files.move(restored, Path.of(path()), StandardCopyOption.REPLACE_EXISTING);
    open();
    assertThat(store.mailbox().fetchMessages(OH_A, 10)).hasSize(2);
  }

  @Test
  void aTruncatedFileIsRenamed() throws Exception {
    seed();
    byte[] whole = Files.readAllBytes(Path.of(path()));
    Files.write(Path.of(path()), Arrays.copyOf(whole, whole.length / 2));

    open();

    assertThat(backups()).hasSize(1);
    assertThat(store.handles().putWithinCap(OH_A, handle(), 10)).isEqualTo(PutOutcome.CREATED);
  }

  private void assertRefusesEverything() {
    assertThat(store.handles().putWithinCap(OH_A, handle(), 10)).isEqualTo(PutOutcome.REFUSED_BUSY);
    assertThat(store.mailbox().addMessage(OH_A, msg("x")))
        .isEqualTo(OutboundMailboxStore.AddResult.REJECTED_BUSY);
    assertThat(new OutboundService(store, NODE_ID).depositMessage(OH_B, new byte[1]))
        .isEqualTo(OutboundService.DepositResult.BUSY);
  }

  /**
   * A new file with all three maps, so that opening it writes nothing, and an entry whose node the
   * walk over the keys cannot read.
   */
  private void writeUnwalkableFile() {
    DB raw = raw();
    raw.hashMap("handlesV2", Serializer.STRING, Serializer.BYTE_ARRAY).createOrOpen();
    raw.hashMap("seqCountersV1", Serializer.STRING, Serializer.LONG).createOrOpen();
    raw.treeMap("mailboxItemsV2", Serializer.STRING, new WrongLengthInNode())
        .createOrOpen()
        .put(OH_A.toHex() + ":" + String.format("%019d", 9), new byte[1]);
    raw.commit();
    raw.close();
  }

  private List<Path> backups() throws IOException {
    try (Stream<Path> files = Files.list(dir)) {
      return files.filter(p -> p.getFileName().toString().contains(".damaged-")).sorted().toList();
    }
  }

  @Test
  void aFailedRollbackIsTriedAgainBeforeAnythingIsRead() {
    seed();
    open();
    AtomicBoolean failRollback = new AtomicBoolean(true);
    store.beforeRollback =
        () -> {
          if (failRollback.get()) {
            throw new IllegalStateException("rollback failed");
          }
        };
    failCommit.set(true);
    assertThatThrownBy(() -> store.mailbox().addMessage(OH_A, msg("lost"))).hasMessage("disk full");

    assertThatThrownBy(() -> store.mailbox().fetchMessages(OH_A, 10)).hasMessage("rollback failed");
    failRollback.set(false);

    assertThat(store.mailbox().lastAssignedSeq(OH_A)).isEqualTo(1001);
    assertThat(store.mailbox().fetchMessages(OH_A, 10)).hasSize(2);
  }

  @Test
  void aClosedStoreDoesNotRebuild() {
    seed();
    open();
    store.beforeRollback =
        () -> {
          throw new IllegalStateException("rollback failed");
        };
    failCommit.set(true);
    assertThatThrownBy(() -> store.mailbox().addMessage(OH_A, msg("lost"))).hasMessage("disk full");
    store.close();

    assertThat(store.mailbox().addMessage(OH_A, msg("late")))
        .isEqualTo(OutboundMailboxStore.AddResult.REJECTED_BUSY);
    assertThat(store.removeHandle(OH_A)).isFalse();
    assertThat(store.mailbox().fetchMessages(OH_A, 10)).hasSizeLessThanOrEqualTo(2);
    // closing did not commit what had failed
    open();
    assertThat(store.mailbox().lastAssignedSeq(OH_A)).isEqualTo(1001);
  }

  /** For a failure of MapDB's own read and put, which a damaged file cannot produce at will. */
  @Test
  void aRecordThatCannotBeReplacedRefusesOnlyThatRegistration() {
    store = OutboundStore.inMemory();
    Map<String, HandleRecord> persisted =
        new HashMap<>() {
          @Override
          public HandleRecord get(Object key) {
            if (OH_A.toHex().equals(key)) {
              throw new UncheckedIOException(new IOException("read error"));
            }
            return super.get(key);
          }

          @Override
          public HandleRecord put(String key, HandleRecord value) {
            if (OH_A.toHex().equals(key) && containsKey(key)) {
              get(key);
            }
            return super.put(key, value);
          }
        };
    persisted.put(OH_B.toHex(), handle());
    persisted.putIfAbsent(OH_A.toHex(), handle());
    OutboundHandleStore handles = new OutboundHandleStore(store, persisted);

    assertThat(handles.putWithinCap(OH_A, handle(), 10)).isEqualTo(PutOutcome.REFUSED_BUSY);
    // also for a registration that does not wait, which is what a request makes
    assertThat(OutboundStore.join(handles.putWithinCapLater(OH_A, handle(), 10, null, 10)))
        .isEqualTo(PutOutcome.REFUSED_BUSY);

    assertThat(handles.get(OH_A)).isNull();
    assertThat(handles.unreadableCount()).isEqualTo(1);
    assertThat(handles.get(OH_B)).isNotNull();
  }

  /** Before the store opens the map, or MapDB would keep its own serializer. */
  private void damageCounter(OhId id) {
    DB raw = raw();
    raw.hashMap("seqCountersV1", Serializer.STRING, WRONG_LENGTH)
        .createOrOpen()
        .put(id.toHex(), new byte[1]);
    raw.commit();
    raw.close();
  }

  private static MailItem msg(String payload) {
    return MailItem.newBuilder().setPayload(ByteString.copyFromUtf8(payload)).build();
  }

  private static HandleRecord handle() {
    return new HandleRecord(
        new byte[32], 1L, Long.MAX_VALUE, new byte[64], Long.MAX_VALUE, NODE_ID.getBytes());
  }

  private String path() {
    return dir.resolve("o.mapdb").toString();
  }

  private DB raw() {
    return DBMaker.fileDB(path()).transactionEnable().make();
  }

  /** Two handles, two entries for the first and one for the second. */
  private void seed() {
    open();
    store.handles().put(OH_A, handle());
    store.handles().put(OH_B, handle());
    store.mailbox().addMessage(OH_A, msg("1"));
    store.mailbox().addMessage(OH_A, msg("2"));
    store.mailbox().addMessage(OH_B, msg("1"));
    store.close();
  }

  private void putRecord(Serializer<byte[]> serializer, OhId id, byte[] bytes) {
    DB raw = raw();
    raw.hashMap("handlesV2", Serializer.STRING, serializer).createOrOpen().put(id.toHex(), bytes);
    raw.commit();
    raw.close();
  }

  private void open() {
    store =
        OutboundStore.fileBacked(
            path(),
            commit -> {
              if (failCommit.compareAndSet(true, false)) {
                throw new IllegalStateException("disk full");
              }
              commit.run();
            });
  }

  private void failOneCommit() {
    failCommit.set(true);
    assertThatThrownBy(() -> store.mailbox().addMessage(OH_B, msg("lost"))).hasMessage("disk full");
  }
}
