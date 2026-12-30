package im.redpanda.mailbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.ByteString;
import im.redpanda.identity.KademliaId;
import im.redpanda.mailbox.OutboundHandleStore.HandleRecord;
import im.redpanda.outbound.v1.MailItem;
import java.io.File;
import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.Map;
import java.util.NavigableMap;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mapdb.DB;
import org.mapdb.DBException;
import org.mapdb.DBMaker;
import org.mapdb.Serializer;
import org.mapdb.StoreTx;

/**
 * T109: the handle registry and the mailboxes are one transactional store. These tests pin the two
 * properties that the pre-T109 two-database layout could not give: a half-executed operation leaves
 * no inconsistent state, and the in-memory counters are projections that are rebuilt correctly.
 */
class OutboundStoreTest {

  @TempDir public File tempFolder;

  private static final KademliaId HOST = new KademliaId();

  private static final OhId OH_A = OhId.fromHex("aa".repeat(OhId.GARLIC_BYTES));
  private static final OhId OH_B = OhId.fromHex("bb".repeat(OhId.GARLIC_BYTES));
  private static final byte[] AUTH_KEY = new byte[65];

  private static MailItem msg(String payload) {
    return MailItem.newBuilder().setPayload(ByteString.copyFromUtf8(payload)).build();
  }

  private static HandleRecord handle(long now, long ttlMs) {
    return new HandleRecord(AUTH_KEY, now, now + ttlMs);
  }

  /**
   * The production MapDB serializer of the handle records — the catalog pins the serializer of a
   * named map, so a test that writes {@code handlesV2} directly has to use the same one.
   */
  @SuppressWarnings("unchecked")
  private static Serializer<HandleRecord> handleRecordSerializer() throws Exception {
    java.lang.reflect.Field field =
        OutboundStore.class.getDeclaredField("HANDLE_RECORD_SERIALIZER");
    field.setAccessible(true);
    return (Serializer<HandleRecord>) field.get(null);
  }

  private String dbPath() throws IOException {
    File dir = new File(tempFolder, "store-" + System.nanoTime());
    if (!dir.mkdirs()) {
      throw new IOException("could not create " + dir);
    }
    return new File(dir, "outbound.mapdb").getAbsolutePath();
  }

  // --- expiry cleanup: handle and mailbox go together, no re-alignment helper involved ---

  @Test
  void cleanupExpiredHandles_removesExpiredHandleWithItsMailboxAndKeepsTheRest() {
    OutboundStore store = OutboundStore.inMemory();
    long now = System.currentTimeMillis();
    store.handles().put(OH_A, handle(now, 10_000));
    store.handles().put(OH_B, handle(now - 5_000, 4_000)); // expired 1 s ago
    store.mailbox().addMessage(OH_A, msg("keep"));
    store.mailbox().addMessage(OH_B, msg("drop"));

    assertThat(store.cleanupExpiredHandles(now)).isEqualTo(1);

    assertThat(store.handles().get(OH_B)).isNull();
    assertThat(store.mailbox().fetchMessages(OH_B, 10, 0)).isEmpty();
    assertThat(store.handles().get(OH_A)).isNotNull();
    assertThat(store.mailbox().fetchMessages(OH_A, 10, 0)).hasSize(1);
  }

  @Test
  void cleanupExpiredHandles_removesPreT129HandleWhoseKeyIsNoLongerAValidOhId() throws Exception {
    // T129: before T129 an oh_id could be 16..64 bytes. A handle persisted with a 32-byte key can
    // no
    // longer be decoded into an OhId, but must still expire together with its mailbox and
    // watermark — and must not break the announce listing for the valid handles next to it.
    String path = dbPath();
    String legacyKey = "cc".repeat(32);
    long now = System.currentTimeMillis();
    Serializer<HandleRecord> recordSerializer = handleRecordSerializer();
    DB raw = DBMaker.fileDB(path).transactionEnable().make();
    try {
      raw.hashMap("handlesV2", Serializer.STRING, recordSerializer)
          .createOrOpen()
          .put(legacyKey, handle(now - 5_000, 4_000)); // expired 1 s ago
      raw.treeMap("mailboxItemsV2", Serializer.STRING, Serializer.BYTE_ARRAY)
          .createOrOpen()
          .put(legacyKey + ":" + String.format("%019d", 1L), msg("legacy").toByteArray());
      raw.hashMap("seqCountersV1", Serializer.STRING, Serializer.LONG)
          .createOrOpen()
          .put(legacyKey, 1L);
      raw.commit();
    } finally {
      raw.close();
    }

    OutboundStore store = OutboundStore.fileBacked(path);
    try {
      store
          .handles()
          .put(
              OH_A,
              new HandleRecord(
                  AUTH_KEY, now, now + 60_000, new byte[64], now + 60_000, HOST.getBytes()));
      assertThat(store.handles().listActiveOhIds(now - 10_000, false, HOST)).containsExactly(OH_A);

      assertThat(store.cleanupExpiredHandles(now)).isEqualTo(1);
      assertThat(store.handles().listActiveOhIds(now, false, HOST)).containsExactly(OH_A);
    } finally {
      store.close();
    }

    DB reopened = DBMaker.fileDB(path).transactionEnable().make();
    try {
      Map<String, HandleRecord> handles =
          reopened.hashMap("handlesV2", Serializer.STRING, recordSerializer).createOrOpen();
      NavigableMap<String, byte[]> items =
          reopened
              .treeMap("mailboxItemsV2", Serializer.STRING, Serializer.BYTE_ARRAY)
              .createOrOpen();
      Map<String, Long> watermarks =
          reopened.hashMap("seqCountersV1", Serializer.STRING, Serializer.LONG).createOrOpen();
      assertThat(handles).containsOnlyKeys(OH_A.toHex());
      assertThat(items).isEmpty();
      assertThat(watermarks).doesNotContainKey(legacyKey);
    } finally {
      reopened.close();
    }
  }

  @Test
  void cleanupExpiredHandles_isANoopWithoutExpiredHandles() {
    OutboundStore store = OutboundStore.inMemory();
    long now = System.currentTimeMillis();
    store.handles().put(OH_A, handle(now, 10_000));

    assertThat(store.cleanupExpiredHandles(now)).isZero();
    assertThat(store.handles().get(OH_A)).isNotNull();
  }

  // --- atomicity: a revoke that fails half way leaves neither store changed ---

  @Test
  void failedRevoke_leavesHandleMailboxAndCountersUnchanged() throws Exception {
    String path = dbPath();
    OutboundStore store = OutboundStore.fileBacked(path);
    long usedBytes;
    try {
      store.handles().put(OH_A, handle(System.currentTimeMillis(), 60_000));
      store.mailbox().addMessage(OH_A, msg("m1"));
      store.mailbox().addMessage(OH_A, msg("m2"));
      usedBytes = store.mailbox().usedBytes(OH_A);
      assertThat(usedBytes).isPositive();

      // Same shape as OutboundService.handleRevoke, but the transaction fails after the handle and
      // the mailbox items have already been removed inside it.
      Runnable failingRevoke =
          () -> {
            store.removeHandle(OH_A);
            throw new IllegalStateException("boom");
          };
      assertThatThrownBy(() -> store.tx(failingRevoke))
          .isInstanceOf(IllegalStateException.class)
          .hasMessage("boom");

      // Nothing was applied: handle, items, byte counter and sequence watermark are all back.
      assertThat(store.handles().get(OH_A)).isNotNull();
      assertThat(store.mailbox().fetchMessages(OH_A, 10, 0)).hasSize(2);
      assertThat(store.mailbox().usedBytes(OH_A)).isEqualTo(usedBytes);
      assertThat(store.mailbox().lastAssignedSeq(OH_A)).isEqualTo(2L);
      // The rebuilt sequence projection keeps assigning after the watermark.
      store.mailbox().addMessage(OH_A, msg("m3"));
      assertThat(store.mailbox().fetchMessages(OH_A, 10, 2).get(0).getSequenceId()).isEqualTo(3L);
    } finally {
      store.close();
    }

    // And the same holds for the persisted state after a restart.
    OutboundStore reopened = OutboundStore.fileBacked(path);
    try {
      assertThat(reopened.handles().get(OH_A)).isNotNull();
      assertThat(reopened.mailbox().fetchMessages(OH_A, 10, 0)).hasSize(3);
      assertThat(reopened.mailbox().usedBytes(OH_A)).isGreaterThan(usedBytes);
    } finally {
      reopened.close();
    }
  }

  @Test
  void failedRegisterWithDeposit_persistsNeitherHandleNorItem() throws Exception {
    String path = dbPath();
    OutboundStore store = OutboundStore.fileBacked(path);
    try {
      // One transaction writing to both maps — the pre-T109 layout would have committed the handle
      // (first database) and lost the item (second database), or vice versa.
      Runnable failingRegister =
          () -> {
            store.handles().put(OH_A, handle(System.currentTimeMillis(), 60_000));
            store.mailbox().addMessage(OH_A, msg("m1"));
            throw new IllegalStateException("boom");
          };
      assertThatThrownBy(() -> store.tx(failingRegister)).isInstanceOf(IllegalStateException.class);

      assertThat(store.handles().get(OH_A)).isNull();
      assertThat(store.mailbox().fetchMessages(OH_A, 10, 0)).isEmpty();
      assertThat(store.mailbox().lastAssignedSeq(OH_A)).isZero();
      assertThat(store.mailbox().usedBytes(OH_A)).isZero();
    } finally {
      store.close();
    }

    OutboundStore reopened = OutboundStore.fileBacked(path);
    try {
      assertThat(reopened.handles().get(OH_A)).isNull();
      assertThat(reopened.mailbox().fetchMessages(OH_A, 10, 0)).isEmpty();
      assertThat(reopened.mailbox().lastAssignedSeq(OH_A)).isZero();
    } finally {
      reopened.close();
    }
  }

  /**
   * TD112: the two tests above throw <i>around</i> the store calls, after every map write has
   * returned. Here the failure comes from <i>inside</i> a MapDB write: the last write of {@code
   * addMessage} (the persisted sequence watermark) reaches MapDB and then throws, after the method
   * has already speculatively advanced the sequence projection, added to the byte projection and
   * written the item. The rollback has to undo the uncommitted MapDB writes and {@code
   * rebuildProjections()} has to bring the counters back to the committed state. Unlike the tests
   * above, the failure hits the outermost transaction before {@code markDirty()} ran, so a rollback
   * that wrongly depended on the dirty flag would leave the item behind.
   */
  @Test
  void depositFailingInsideAMapDbWrite_rollsBackItemsAndProjections() throws Exception {
    String path = dbPath();
    OutboundStore store = OutboundStore.fileBacked(path);
    long usedBytes;
    try {
      store.handles().put(OH_A, handle(System.currentTimeMillis(), 60_000));
      store.mailbox().addMessage(OH_A, msg("m1"));
      usedBytes = store.mailbox().usedBytes(OH_A);

      AtomicBoolean failNextPut = new AtomicBoolean(true);
      injectFailure(
          store.mailbox(),
          OutboundMailboxStore.class.getDeclaredField("mailboxItems"),
          NavigableMap.class,
          "put",
          true,
          failNextPut);

      assertThatThrownBy(() -> store.mailbox().addMessage(OH_A, msg("m2")))
          .isInstanceOf(DBException.class)
          .hasMessage("injected MapDB failure in put");
      assertThat(failNextPut).as("the failure was injected inside the deposit").isFalse();

      // The item write and both projection updates that ran before the failure are gone.
      assertThat(store.mailbox().fetchMessages(OH_A, 10, 0))
          .extracting(MailItem::getSequenceId)
          .containsExactly(1L);
      assertThat(store.mailbox().usedBytes(OH_A)).isEqualTo(usedBytes);
      assertThat(store.mailbox().lastAssignedSeq(OH_A)).isEqualTo(1001L);
      // The numbers go on above the reservation, in which the failed deposit had one.
      store.mailbox().addMessage(OH_A, msg("m2-retry"));
      assertThat(store.mailbox().fetchMessages(OH_A, 10, 1).get(0).getSequenceId())
          .isEqualTo(1002L);
    } finally {
      store.close();
    }

    OutboundStore reopened = OutboundStore.fileBacked(path);
    try {
      assertThat(reopened.mailbox().fetchMessages(OH_A, 10, 0))
          .extracting(item -> item.getPayload().toStringUtf8())
          .containsExactly("m1", "m2-retry");
      assertThat(reopened.mailbox().lastAssignedSeq(OH_A)).isEqualTo(2002L);
    } finally {
      reopened.close();
    }
  }

  /**
   * TD112, commit half: the deposit itself completes (item, watermark and both projections are
   * written), then {@code DB.commit()} fails. The transaction must roll the uncommitted writes back
   * and rebuild the projections exactly as for a failing write.
   */
  @Test
  void depositFailingInsideCommit_rollsBackItemsAndProjections() throws Exception {
    String path = dbPath();
    OutboundStore store = OutboundStore.fileBacked(path);
    long usedBytes;
    try {
      store.handles().put(OH_A, handle(System.currentTimeMillis(), 60_000));
      store.mailbox().addMessage(OH_A, msg("m1"));
      usedBytes = store.mailbox().usedBytes(OH_A);

      AtomicBoolean failNextCommit = new AtomicBoolean(true);
      DB db = (DB) readField(OutboundStore.class, store, "db");
      Field storeField = DB.class.getDeclaredField("store");
      injectFailure(db, storeField, StoreTx.class, "commit", false, failNextCommit);

      assertThatThrownBy(() -> store.mailbox().addMessage(OH_A, msg("m2")))
          .isInstanceOf(DBException.class)
          .hasMessage("injected MapDB failure in commit");
      assertThat(failNextCommit).as("the failure was injected into the commit").isFalse();

      assertThat(store.mailbox().fetchMessages(OH_A, 10, 0))
          .extracting(MailItem::getSequenceId)
          .containsExactly(1L);
      assertThat(store.mailbox().usedBytes(OH_A)).isEqualTo(usedBytes);
      assertThat(store.mailbox().lastAssignedSeq(OH_A)).isEqualTo(1001L);
      store.mailbox().addMessage(OH_A, msg("m2-retry"));
      assertThat(store.mailbox().fetchMessages(OH_A, 10, 1).get(0).getSequenceId())
          .isEqualTo(1002L);
    } finally {
      store.close();
    }

    OutboundStore reopened = OutboundStore.fileBacked(path);
    try {
      assertThat(reopened.mailbox().fetchMessages(OH_A, 10, 0))
          .extracting(item -> item.getPayload().toStringUtf8())
          .containsExactly("m1", "m2-retry");
      assertThat(reopened.mailbox().lastAssignedSeq(OH_A)).isEqualTo(2002L);
    } finally {
      reopened.close();
    }
  }

  private static Object readField(Class<?> owner, Object target, String name) throws Exception {
    Field field = owner.getDeclaredField(name);
    field.setAccessible(true);
    return field.get(target);
  }

  /**
   * Replaces {@code field} of {@code target} (a MapDB map or store) with a proxy of {@code iface}
   * that forwards every call to the original, except that the next call of {@code method} while
   * {@code armed} is set throws a {@link DBException} — after the original ran ({@code
   * afterDelegate}, a write that reached MapDB) or instead of it (a commit that never happened).
   * Test-only reflection: no production seam is needed for either injection point.
   */
  private static void injectFailure(
      Object target,
      Field field,
      Class<?> iface,
      String method,
      boolean afterDelegate,
      AtomicBoolean armed)
      throws Exception {
    field.setAccessible(true);
    Object delegate = field.get(target);
    InvocationHandler handler =
        (proxy, called, args) -> {
          boolean fail = called.getName().equals(method) && armed.compareAndSet(true, false);
          if (fail && !afterDelegate) {
            throw new DBException("injected MapDB failure in " + method);
          }
          Object result;
          try {
            result = called.invoke(delegate, args);
          } catch (InvocationTargetException e) {
            throw e.getCause();
          }
          if (fail) {
            throw new DBException("injected MapDB failure in " + method);
          }
          return result;
        };
    field.set(
        target,
        Proxy.newProxyInstance(
            OutboundStoreTest.class.getClassLoader(), new Class<?>[] {iface}, handler));
  }

  @Test
  void successfulRevoke_removesHandleAndMailboxAcrossRestart() throws Exception {
    String path = dbPath();
    OutboundStore store = OutboundStore.fileBacked(path);
    try {
      store.handles().put(OH_A, handle(System.currentTimeMillis(), 60_000));
      store.mailbox().addMessage(OH_A, msg("m1"));
      store.removeHandle(OH_A);
      assertThat(store.handles().get(OH_A)).isNull();
      assertThat(store.mailbox().fetchMessages(OH_A, 10, 0)).isEmpty();
    } finally {
      store.close();
    }

    OutboundStore reopened = OutboundStore.fileBacked(path);
    try {
      assertThat(reopened.handles().get(OH_A)).isNull();
      assertThat(reopened.mailbox().fetchMessages(OH_A, 10, 0)).isEmpty();
      // T40: the mailbox was dropped with its handle, so a re-registered mailbox starts at 1 again
      assertThat(reopened.mailbox().lastAssignedSeq(OH_A)).isZero();
    } finally {
      reopened.close();
    }
  }

  // --- the deposit path must not race a revoke into an orphaned mailbox ---

  @Test
  void concurrentDepositAndRevoke_neverLeaveAnItemWithoutItsHandle() throws Exception {
    OutboundStore store = OutboundStore.inMemory();
    OutboundService service = new OutboundService(store, new KademliaId());
    ExecutorService pool = Executors.newFixedThreadPool(2);
    try {
      for (int round = 0; round < 200; round++) {
        OhId ohId = OhId.fromHex("00".repeat(OhId.GARLIC_BYTES - 4) + String.format("%08x", round));
        store.handles().put(ohId, handle(System.currentTimeMillis(), 60_000));
        CyclicBarrier start = new CyclicBarrier(2);
        Future<?> deposit =
            pool.submit(
                () -> {
                  start.await();
                  service.depositMessage(
                      ohId, "payload".getBytes(java.nio.charset.StandardCharsets.UTF_8));
                  return null;
                });
        Future<?> revoke =
            pool.submit(
                () -> {
                  start.await();
                  store.removeHandle(ohId);
                  return null;
                });
        deposit.get(10, TimeUnit.SECONDS);
        revoke.get(10, TimeUnit.SECONDS);

        // Whichever order the two transactions ran in, the handle is gone afterwards and its
        // mailbox must be gone with it: either the deposit committed first and the revoke removed
        // both, or the revoke committed first and the deposit found no handle (NOT_FOUND). A
        // deposit that checked the handle before the revoke and wrote the item after it would
        // leave an item nothing can ever reach or clean up.
        assertThat(store.handles().get(ohId)).isNull();
        assertThat(store.mailbox().fetchMessages(ohId, 10, 0))
            .as("orphaned mailbox items for round %d", round)
            .isEmpty();
      }
    } finally {
      pool.shutdownNow();
    }
  }

  // --- projections: sequence and byte counters are rebuilt from the persisted state on open ---

  @Test
  void restart_rebuildsSequenceAndByteCountersFromPersistedState() throws Exception {
    String path = dbPath();
    long usedBytes;
    OutboundStore store = OutboundStore.fileBacked(path);
    try {
      store.handles().put(OH_A, handle(System.currentTimeMillis(), 60_000));
      store.mailbox().addMessage(OH_A, msg("m1"));
      store.mailbox().addMessage(OH_A, msg("m2"));
      usedBytes = store.mailbox().usedBytes(OH_A);
    } finally {
      store.close();
    }

    OutboundStore reopened = OutboundStore.fileBacked(path);
    try {
      assertThat(reopened.mailbox().usedBytes(OH_A)).isEqualTo(usedBytes);
      assertThat(reopened.mailbox().lastAssignedSeq(OH_A)).isEqualTo(1001L);
      reopened.mailbox().addMessage(OH_A, msg("m3"));
      assertThat(reopened.mailbox().fetchMessages(OH_A, 10, 2).get(0).getSequenceId())
          .isEqualTo(1002L);
      assertThat(reopened.mailbox().usedBytes(OH_A)).isGreaterThan(usedBytes);

      // Acking frees the byte projection again
      reopened.mailbox().deleteUpTo(OH_A, 1002);
      assertThat(reopened.mailbox().usedBytes(OH_A)).isZero();
      assertThat(reopened.mailbox().lastAssignedSeq(OH_A)).isEqualTo(1002L);
    } finally {
      reopened.close();
    }
  }

  // --- T117 / TD111: the handle records are explicit JSON, not Serializer.JAVA ---

  /**
   * The lease fields have to survive a restart exactly: an auth key that comes back wrong rejects
   * every fetch of that mailbox, an expiry that comes back wrong silently changes the lease.
   */
  @Test
  void handleRecordFieldsSurviveARestart() throws Exception {
    String path = dbPath();
    byte[] authKey = new byte[65];
    for (int i = 0; i < authKey.length; i++) {
      authKey[i] = (byte) (i + 1);
    }

    OutboundStore store = OutboundStore.fileBacked(path);
    store.handles().put(OH_A, new HandleRecord(authKey, 1_700_000_000_000L, 1_700_000_060_000L));
    store.close();

    OutboundStore reopened = OutboundStore.fileBacked(path);
    try {
      HandleRecord loaded = reopened.handles().get(OH_A);
      assertThat(loaded).isNotNull();
      assertThat(loaded.getOhAuthPublicKey()).isEqualTo(authKey);
      assertThat(loaded.getCreatedAtMs()).isEqualTo(1_700_000_000_000L);
      assertThat(loaded.getExpiresAtMs()).isEqualTo(1_700_000_060_000L);
    } finally {
      reopened.close();
    }
  }

  /** No node state may be Java-serialized any more (DDD review §5, T117/TD111). */
  @Test
  void handleStorePinsNoClassName() throws Exception {
    String path = dbPath();
    OutboundStore store = OutboundStore.fileBacked(path);
    store.handles().put(OH_A, handle(System.currentTimeMillis(), 60_000));
    store.close();

    String raw =
        new String(
            java.nio.file.Files.readAllBytes(java.nio.file.Path.of(path)),
            java.nio.charset.StandardCharsets.ISO_8859_1);

    assertThat(raw)
        .as("the handle record must be stored as its own JSON, with no class name pinned")
        .contains("ohAuthPublicKey")
        .doesNotContain("im.redpanda.mailbox.OutboundHandleStore");
  }

  /**
   * Copilot review of #338: a handle record missing a field must be an unreadable record, not a
   * lease with a null auth key (which NPEs in OutboundAuth.verifySignature) or defaulted
   * timestamps.
   */
  @Test
  void handleRecordWithoutItsFieldsIsRejected() {
    assertThatThrownBy(
            () ->
                HandleRecord.fromJsonBytes(
                    "{\"createdAtMs\":1,\"expiresAtMs\":2}"
                        .getBytes(java.nio.charset.StandardCharsets.UTF_8)))
        .isInstanceOf(IOException.class)
        .hasMessageContaining("ohAuthPublicKey");

    assertThatThrownBy(
            () ->
                HandleRecord.fromJsonBytes(
                    "{\"ohAuthPublicKey\":\"AAA=\"}"
                        .getBytes(java.nio.charset.StandardCharsets.UTF_8)))
        .isInstanceOf(IOException.class)
        .hasMessageContaining("timestamps");
  }
}
