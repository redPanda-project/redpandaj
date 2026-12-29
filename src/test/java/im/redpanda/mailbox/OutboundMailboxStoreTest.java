package im.redpanda.mailbox;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.ByteString;
import im.redpanda.outbound.v1.MailItem;
import java.io.File;
import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.TreeMap;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mapdb.DB;
import org.mapdb.DBMaker;
import org.mapdb.Serializer;

public class OutboundMailboxStoreTest {

  @TempDir public File tempFolder;

  private OutboundMailboxStore store;
  private OhId ohId;

  @BeforeEach
  void setUp() {
    store = OutboundStore.inMemory().mailbox();
    ohId = OhId.fromHex("12".repeat(OhId.GARLIC_BYTES));
  }

  private static MailItem msg(String payload) {
    return MailItem.newBuilder().setPayload(ByteString.copyFromUtf8(payload)).build();
  }

  // --- AC: MailItem has monotone sequence_id per OH ---

  @Test
  void addMessage_assignsMonotoneSequenceIds() {
    MailItem item1 = MailItem.newBuilder().setPayload(ByteString.copyFromUtf8("msg1")).build();
    MailItem item2 = MailItem.newBuilder().setPayload(ByteString.copyFromUtf8("msg2")).build();

    store.addMessage(ohId, item1);
    store.addMessage(ohId, item2);

    List<MailItem> messages = store.fetchMessages(ohId, 10, 0);
    assertThat(messages).hasSize(2);
    assertThat(messages.get(0).getSequenceId()).isEqualTo(1L);
    assertThat(messages.get(1).getSequenceId()).isEqualTo(2L);
    assertThat(messages.get(0).getPayload().toStringUtf8()).isEqualTo("msg1");
    assertThat(messages.get(1).getPayload().toStringUtf8()).isEqualTo("msg2");
  }

  @Test
  void addMessage_sequenceIdsAreIndependentPerOh() {
    OhId ohId2 = OhId.fromHex("ab".repeat(OhId.GARLIC_BYTES));

    store.addMessage(ohId, MailItem.newBuilder().setPayload(ByteString.copyFromUtf8("a")).build());
    store.addMessage(ohId2, MailItem.newBuilder().setPayload(ByteString.copyFromUtf8("b")).build());
    store.addMessage(ohId, MailItem.newBuilder().setPayload(ByteString.copyFromUtf8("c")).build());

    List<MailItem> ohItems = store.fetchMessages(ohId, 10, 0);
    assertThat(ohItems).hasSize(2);
    assertThat(ohItems.get(0).getSequenceId()).isEqualTo(1L);
    assertThat(ohItems.get(1).getSequenceId()).isEqualTo(2L);

    List<MailItem> oh2Items = store.fetchMessages(ohId2, 10, 0);
    assertThat(oh2Items).hasSize(1);
    assertThat(oh2Items.get(0).getSequenceId()).isEqualTo(1L);
  }

  // --- AC: fetchMessages with afterSequence cursor ---

  @Test
  void fetchMessages_withAfterSequenceCursor_returnsOnlyNewerItems() {
    for (int i = 0; i < 5; i++) {
      store.addMessage(
          ohId, MailItem.newBuilder().setPayload(ByteString.copyFromUtf8("msg" + i)).build());
    }

    // Fetch first 2 (afterSequence=0 → seqId > 0)
    List<MailItem> batch1 = store.fetchMessages(ohId, 2, 0);
    assertThat(batch1).hasSize(2);
    assertThat(batch1.get(0).getPayload().toStringUtf8()).isEqualTo("msg0");
    assertThat(batch1.get(0).getSequenceId()).isEqualTo(1L);

    // next_cursor = highest seqId = 2; fetch after seqId 2
    List<MailItem> batch2 = store.fetchMessages(ohId, 2, 2);
    assertThat(batch2).hasSize(2);
    assertThat(batch2.get(0).getPayload().toStringUtf8()).isEqualTo("msg2");
    assertThat(batch2.get(0).getSequenceId()).isEqualTo(3L);

    // next_cursor = 4; fetch after seqId 4
    List<MailItem> batch3 = store.fetchMessages(ohId, 2, 4);
    assertThat(batch3).hasSize(1);
    assertThat(batch3.get(0).getPayload().toStringUtf8()).isEqualTo("msg4");
    assertThat(batch3.get(0).getSequenceId()).isEqualTo(5L);
  }

  @Test
  void fetchMessages_emptyMailbox_returnsEmptyList() {
    assertThat(store.fetchMessages(ohId, 10, 0)).isEmpty();
  }

  @Test
  void fetchMessages_afterSequenceExceedsMax_returnsEmpty() {
    store.addMessage(ohId, MailItem.newBuilder().setPayload(ByteString.copyFromUtf8("x")).build());
    assertThat(store.fetchMessages(ohId, 10, 100)).isEmpty();
  }

  // --- AC: deleteUpTo removes items with sequence_id <= ackedSeqId ---

  @Test
  void deleteUpTo_removesItemsUpToSequenceId() {
    for (int i = 1; i <= 5; i++) {
      store.addMessage(
          ohId, MailItem.newBuilder().setPayload(ByteString.copyFromUtf8("msg" + i)).build());
    }

    store.deleteUpTo(ohId, 3);

    List<MailItem> remaining = store.fetchMessages(ohId, 10, 0);
    assertThat(remaining).hasSize(2);
    assertThat(remaining.get(0).getSequenceId()).isEqualTo(4L);
    assertThat(remaining.get(1).getSequenceId()).isEqualTo(5L);
  }

  @Test
  void deleteUpTo_allItems_leavesEmptyMailbox() {
    store.addMessage(ohId, MailItem.newBuilder().setPayload(ByteString.copyFromUtf8("a")).build());
    store.addMessage(ohId, MailItem.newBuilder().setPayload(ByteString.copyFromUtf8("b")).build());

    store.deleteUpTo(ohId, 2);

    assertThat(store.fetchMessages(ohId, 10, 0)).isEmpty();
  }

  @Test
  void deleteUpTo_noop_whenSequenceIdBeforeFirstItem() {
    store.addMessage(ohId, MailItem.newBuilder().setPayload(ByteString.copyFromUtf8("a")).build());

    store.deleteUpTo(ohId, 0);

    assertThat(store.fetchMessages(ohId, 10, 0)).hasSize(1);
  }

  // --- AC: deleteAll removes all items for an OH ---

  @Test
  void deleteAll_removesAllItemsForOh() {
    OhId ohId2 = OhId.fromHex("ab".repeat(OhId.GARLIC_BYTES));
    store.addMessage(ohId, MailItem.newBuilder().setPayload(ByteString.copyFromUtf8("a")).build());
    store.addMessage(ohId2, MailItem.newBuilder().setPayload(ByteString.copyFromUtf8("b")).build());

    store.deleteAll(ohId);

    assertThat(store.fetchMessages(ohId, 10, 0)).isEmpty();
    assertThat(store.fetchMessages(ohId2, 10, 0)).hasSize(1);
  }

  // --- MS02b AC: full mailbox rejects new deposits (reject-new) and sets overflow flag ---

  @Test
  void addMessage_whenMailboxFull_rejectsNewAndSetsOverflowFlag() {
    // Fill to capacity
    for (int i = 0; i < OutboundMailboxStore.MAX_ITEMS_PER_MAILBOX; i++) {
      OutboundMailboxStore.AddResult result =
          store.addMessage(
              ohId, MailItem.newBuilder().setPayload(ByteString.copyFromUtf8("val" + i)).build());
      assertThat(result).isEqualTo(OutboundMailboxStore.AddResult.ADDED);
    }

    // No overflow yet
    assertThat(store.checkAndClearOverflow(ohId)).isFalse();

    // One more is rejected — nothing stored is displaced
    OutboundMailboxStore.AddResult rejected =
        store.addMessage(
            ohId, MailItem.newBuilder().setPayload(ByteString.copyFromUtf8("overflow")).build());

    assertThat(rejected).isEqualTo(OutboundMailboxStore.AddResult.REJECTED_MAILBOX_FULL);
    assertThat(store.checkAndClearOverflow(ohId)).isTrue();
    // After clearing, flag is gone
    assertThat(store.checkAndClearOverflow(ohId)).isFalse();
  }

  @Test
  void overflowFlag_clearedAfterCheck() {
    for (int i = 0; i <= OutboundMailboxStore.MAX_ITEMS_PER_MAILBOX; i++) {
      store.addMessage(
          ohId, MailItem.newBuilder().setPayload(ByteString.copyFromUtf8("v" + i)).build());
    }

    boolean first = store.checkAndClearOverflow(ohId);
    boolean second = store.checkAndClearOverflow(ohId);
    assertThat(first).isTrue();
    assertThat(second).isFalse();
  }

  @Test
  void mailboxLimitRejectNewKeepsOldest() {
    int limit = OutboundMailboxStore.MAX_ITEMS_PER_MAILBOX;
    for (int i = 0; i < limit + 5; i++) {
      store.addMessage(
          ohId, MailItem.newBuilder().setPayload(ByteString.copyFromUtf8("val" + i)).build());
    }

    List<MailItem> messages = store.fetchMessages(ohId, 1000, 0);
    assertThat(messages).hasSize(limit);

    // Reject-new: the first stored items survive, the 5 excess deposits were rejected
    assertThat(messages.get(0).getPayload().toStringUtf8()).isEqualTo("val0");
    assertThat(messages.get(limit - 1).getPayload().toStringUtf8()).isEqualTo("val" + (limit - 1));
  }

  @Test
  void addMessage_afterAckFreesSpace_acceptsAgain() {
    int limit = OutboundMailboxStore.MAX_ITEMS_PER_MAILBOX;
    for (int i = 0; i < limit; i++) {
      store.addMessage(
          ohId, MailItem.newBuilder().setPayload(ByteString.copyFromUtf8("val" + i)).build());
    }
    assertThat(
            store.addMessage(
                ohId, MailItem.newBuilder().setPayload(ByteString.copyFromUtf8("x")).build()))
        .isEqualTo(OutboundMailboxStore.AddResult.REJECTED_MAILBOX_FULL);

    // Acknowledge (delete) the first 10 items — deposits are accepted again
    store.deleteUpTo(ohId, 10);
    assertThat(
            store.addMessage(
                ohId, MailItem.newBuilder().setPayload(ByteString.copyFromUtf8("y")).build()))
        .isEqualTo(OutboundMailboxStore.AddResult.ADDED);
  }

  /** Unreadable entries in front must not leave a page empty, or the cursor never passes them. */
  @Test
  void fetchMessages_unreadableEntriesDoNotUseUpThePage() {
    TreeMap<String, byte[]> items = new TreeMap<>();
    OutboundMailboxStore damaged =
        new OutboundMailboxStore(OutboundStore.inMemory(), items, new HashMap<>());
    for (int i = 0; i < 4; i++) {
      damaged.addMessage(ohId, msg("m" + i));
    }
    // a length-delimited field that says it is longer than what follows
    byte[] unreadable = new byte[1_000];
    unreadable[0] = 0x0a;
    unreadable[1] = 0x7f;
    unreadable[2] = 0x7f;
    items.keySet().stream().limit(2).toList().forEach(key -> items.put(key, unreadable.clone()));

    assertThat(damaged.fetchMessages(ohId, 2, 0, 500))
        .extracting(MailItem::getSequenceId)
        .containsExactly(3L, 4L);
  }

  /** A length-delimited field that says it is longer than what follows. */
  private static byte[] unreadable(int length) {
    byte[] bytes = new byte[length];
    bytes[0] = 0x0a;
    bytes[1] = (byte) 0xff;
    bytes[2] = (byte) 0xff;
    bytes[3] = 0x7f;
    return bytes;
  }

  private TreeMap<String, byte[]> unreadableEntries(int count, int length) {
    TreeMap<String, byte[]> items = new TreeMap<>();
    for (int i = 1; i <= count; i++) {
      items.put(ohId.toHex() + ":" + String.format("%019d", i), unreadable(length));
    }
    return items;
  }

  @Test
  void fetchMessages_freesAMailboxFullOfUnreadableEntries() {
    TreeMap<String, byte[]> items =
        unreadableEntries(OutboundMailboxStore.MAX_ITEMS_PER_MAILBOX, 10);
    OutboundMailboxStore damaged =
        new OutboundMailboxStore(OutboundStore.inMemory(), items, new HashMap<>());
    assertThat(damaged.addMessage(ohId, msg("x")))
        .isEqualTo(OutboundMailboxStore.AddResult.REJECTED_MAILBOX_FULL);

    assertThat(damaged.fetchMessages(ohId, 10, 0)).isEmpty();

    assertThat(items).isEmpty();
    assertThat(damaged.usedBytes(ohId)).isZero();
    assertThat(damaged.addMessage(ohId, msg("x"))).isEqualTo(OutboundMailboxStore.AddResult.ADDED);
  }

  @Test
  void fetchMessages_givesBackTheBytesOfUnreadableEntries() {
    int length = OutboundMailboxStore.MAX_ITEM_BYTES;
    int count = (int) (OutboundMailboxStore.MAX_MAILBOX_BYTES / length);
    OutboundMailboxStore damaged =
        new OutboundMailboxStore(
            OutboundStore.inMemory(), unreadableEntries(count, length), new HashMap<>());
    assertThat(damaged.addMessage(ohId, msg("x")))
        .isEqualTo(OutboundMailboxStore.AddResult.REJECTED_BYTE_QUOTA);

    assertThat(damaged.fetchMessages(ohId, 10, 0)).isEmpty();

    assertThat(damaged.usedBytes(ohId)).isZero();
    assertThat(damaged.addMessage(ohId, msg("x"))).isEqualTo(OutboundMailboxStore.AddResult.ADDED);
  }

  @Test
  void fetchMessages_removesOnlyTheUnreadableEntries() {
    TreeMap<String, byte[]> items = new TreeMap<>();
    OutboundMailboxStore damaged =
        new OutboundMailboxStore(OutboundStore.inMemory(), items, new HashMap<>());
    for (int i = 0; i < 3; i++) {
      damaged.addMessage(ohId, msg("m" + i));
    }
    String middle = items.keySet().stream().skip(1).findFirst().orElseThrow();
    long bytesOfTheOthers = damaged.usedBytes(ohId) - items.get(middle).length;
    items.put(middle, unreadable(items.get(middle).length));

    damaged.fetchMessages(ohId, 10, 0);

    assertThat(damaged.fetchMessages(ohId, 10, 0))
        .extracting(MailItem::getSequenceId)
        .containsExactly(1L, 3L);
    assertThat(items).hasSize(2).doesNotContainKey(middle);
    assertThat(damaged.usedBytes(ohId)).isEqualTo(bytesOfTheOthers);
  }

  @Test
  void fetchMessages_removalOfUnreadableEntriesSurvivesARestart() throws Exception {
    String path =
        new File(newFolder(tempFolder, "junit"), "outbound_mailbox.mapdb").getAbsolutePath();
    DB raw = DBMaker.fileDB(path).transactionEnable().make();
    try {
      raw.treeMap("mailboxItemsV2", Serializer.STRING, Serializer.BYTE_ARRAY)
          .createOrOpen()
          .putAll(unreadableEntries(3, 100));
      raw.commit();
    } finally {
      raw.close();
    }

    OutboundStore firstStore = OutboundStore.fileBacked(path);
    try {
      assertThat(firstStore.mailbox().usedBytes(ohId)).isEqualTo(300);
      assertThat(firstStore.mailbox().fetchMessages(ohId, 10, 0)).isEmpty();
    } finally {
      firstStore.close();
    }

    OutboundStore reopenedStore = OutboundStore.fileBacked(path);
    try {
      assertThat(reopenedStore.mailbox().usedBytes(ohId)).isZero();
    } finally {
      reopenedStore.close();
    }
  }

  // --- MS02b AC: per-item size limit ---

  @Test
  void addMessage_itemAboveSizeLimit_isRejected() {
    byte[] tooLarge = new byte[OutboundMailboxStore.MAX_ITEM_BYTES + 1];

    OutboundMailboxStore.AddResult result =
        store.addMessage(
            ohId, MailItem.newBuilder().setPayload(ByteString.copyFrom(tooLarge)).build());

    assertThat(result).isEqualTo(OutboundMailboxStore.AddResult.REJECTED_ITEM_TOO_LARGE);
    assertThat(store.fetchMessages(ohId, 10, 0)).isEmpty();
  }

  @Test
  void addMessage_itemJustBelowSizeLimit_isAccepted() {
    // Leave room for the message_id/seq/timestamp fields of the serialized MailItem
    byte[] payload = new byte[OutboundMailboxStore.MAX_ITEM_BYTES - 64];

    OutboundMailboxStore.AddResult result =
        store.addMessage(
            ohId, MailItem.newBuilder().setPayload(ByteString.copyFrom(payload)).build());

    assertThat(result).isEqualTo(OutboundMailboxStore.AddResult.ADDED);
  }

  // --- MS02b AC: per-mailbox byte quota independent of item count ---

  // --- T40 (a): persisted sequence counter survives a restart of a fully-acked mailbox ---

  @Test
  void addMessage_afterRestartOfFullyAckedMailbox_continuesSequence() throws Exception {
    String path =
        new File(newFolder(tempFolder, "junit"), "outbound_mailbox.mapdb").getAbsolutePath();

    OutboundStore firstStore = OutboundStore.fileBacked(path);
    try {
      OutboundMailboxStore first = firstStore.mailbox();
      first.addMessage(ohId, msg("m1"));
      List<MailItem> stored = first.fetchMessages(ohId, 10, 0);
      assertThat(stored).hasSize(1);
      assertThat(stored.get(0).getSequenceId()).isEqualTo(1L);

      // Ack (delete) everything — the mailbox is now empty, no surviving item carries the sequence
      first.deleteUpTo(ohId, 1);
      assertThat(first.fetchMessages(ohId, 10, 0)).isEmpty();
    } finally {
      firstStore.close();
    }

    // Reopen on the same path: the counter must resume at 2, not restart at 1
    OutboundStore reopenedStore = OutboundStore.fileBacked(path);
    try {
      OutboundMailboxStore reopened = reopenedStore.mailbox();
      reopened.addMessage(ohId, msg("m2"));
      List<MailItem> stored = reopened.fetchMessages(ohId, 10, 0);
      assertThat(stored).hasSize(1);
      // above the reservation of the first run
      assertThat(stored.get(0).getSequenceId()).isEqualTo(1002L);
    } finally {
      reopenedStore.close();
    }
  }

  // --- T40 cleanup: deleteAll drops the persisted counter, next mailbox life restarts at 1

  @Test
  void deleteAll_resetsPersistedCounter() throws Exception {
    String path =
        new File(newFolder(tempFolder, "junit"), "outbound_mailbox.mapdb").getAbsolutePath();

    OutboundStore firstStore = OutboundStore.fileBacked(path);
    try {
      OutboundMailboxStore first = firstStore.mailbox();
      first.addMessage(ohId, msg("m1"));
      first.addMessage(ohId, msg("m2"));
      assertThat(first.lastAssignedSeq(ohId)).isEqualTo(2L);

      // Handle-expiry cleanup path: the whole mailbox and its counter are wiped
      first.deleteAll(ohId);
      assertThat(first.lastAssignedSeq(ohId)).isZero();
    } finally {
      firstStore.close();
    }

    // A fresh store on the same path assigns seq 1 again for that OH
    OutboundStore reopenedStore = OutboundStore.fileBacked(path);
    try {
      OutboundMailboxStore reopened = reopenedStore.mailbox();
      reopened.addMessage(ohId, msg("m3"));
      List<MailItem> stored = reopened.fetchMessages(ohId, 10, 0);
      assertThat(stored).hasSize(1);
      assertThat(stored.get(0).getSequenceId()).isEqualTo(1L);
    } finally {
      reopenedStore.close();
    }
  }

  // --- T40 (b) unit-level: lastAssignedSeq tracks the highest id ever assigned ---

  @Test
  void lastAssignedSeq_reflectsAssignmentsAndIsZeroForUnknownOh() {
    assertThat(store.lastAssignedSeq(ohId)).isZero();
    store.addMessage(ohId, msg("a"));
    assertThat(store.lastAssignedSeq(ohId)).isEqualTo(1L);
    store.addMessage(ohId, msg("b"));
    assertThat(store.lastAssignedSeq(ohId)).isEqualTo(2L);
    // Deleting items does not lower the last-assigned watermark
    store.deleteUpTo(ohId, 2);
    assertThat(store.lastAssignedSeq(ohId)).isEqualTo(2L);
  }

  @Test
  void addMessage_byteQuotaReached_rejectsBeforeItemCap() {
    // ~63 KiB per item: the 4 MiB quota is hit after ~66 items, far below the 500-item cap
    byte[] payload = new byte[63 * 1024];

    int accepted = 0;
    OutboundMailboxStore.AddResult last = OutboundMailboxStore.AddResult.ADDED;
    for (int i = 0; i < OutboundMailboxStore.MAX_ITEMS_PER_MAILBOX; i++) {
      last =
          store.addMessage(
              ohId, MailItem.newBuilder().setPayload(ByteString.copyFrom(payload)).build());
      if (last != OutboundMailboxStore.AddResult.ADDED) {
        break;
      }
      accepted++;
    }

    assertThat(last).isEqualTo(OutboundMailboxStore.AddResult.REJECTED_BYTE_QUOTA);
    // Quota must bite around MAX_MAILBOX_BYTES / itemSize, well below the 500-item cap
    long approxItems = OutboundMailboxStore.MAX_MAILBOX_BYTES / (63 * 1024);
    assertThat(accepted)
        .isLessThan(OutboundMailboxStore.MAX_ITEMS_PER_MAILBOX)
        .isBetween((int) approxItems - 2, (int) approxItems);
    assertThat(store.checkAndClearOverflow(ohId)).isTrue();

    // Quota is byte-based: freeing items via ack makes room again
    store.deleteUpTo(ohId, 2);
    assertThat(
            store.addMessage(
                ohId, MailItem.newBuilder().setPayload(ByteString.copyFrom(payload)).build()))
        .isEqualTo(OutboundMailboxStore.AddResult.ADDED);
  }

  private static File newFolder(File root, String... subDirs) throws IOException {
    String subFolder = String.join("/", subDirs);
    File result = new File(root, subFolder);
    if (!result.mkdirs()) {
      throw new IOException("Couldn't create folders " + root);
    }
    return result;
  }
}
