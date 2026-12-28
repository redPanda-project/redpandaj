package im.redpanda.mailbox;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.ByteString;
import im.redpanda.outbound.v1.MailItem;
import org.junit.jupiter.api.Test;

/** The exact limits of a mailbox and what its removal gives back. */
class OutboundMailboxStoreLimitsTest {

  private final OutboundMailboxStore store = OutboundStore.inMemory().mailbox();
  private final OhId ohId = OhId.fromHex("34".repeat(OhId.GARLIC_BYTES));

  /** An item of this stored size, for sequence ids of one byte. */
  private static MailItem ofSize(int size) {
    // one tag byte and three length bytes for the payload, two bytes for the sequence id
    return MailItem.newBuilder().setPayload(ByteString.copyFrom(new byte[size - 6])).build();
  }

  @Test
  void itemsOfExactlyTheLargestSizeFillTheQuotaToTheLastByte() {
    int size = OutboundMailboxStore.MAX_ITEM_BYTES;
    long items = OutboundMailboxStore.MAX_MAILBOX_BYTES / size;
    for (int i = 0; i < items; i++) {
      assertThat(store.addMessage(ohId, ofSize(size)))
          .isEqualTo(OutboundMailboxStore.AddResult.ADDED);
    }
    assertThat(store.usedBytes(ohId)).isEqualTo(OutboundMailboxStore.MAX_MAILBOX_BYTES);
    assertThat(store.addMessage(ohId, MailItem.getDefaultInstance()))
        .isEqualTo(OutboundMailboxStore.AddResult.REJECTED_BYTE_QUOTA);

    store.deleteAll(ohId);

    assertThat(store.checkAndClearOverflow(ohId)).isFalse();
    assertThat(store.usedBytes(ohId)).isZero();
    assertThat(store.addMessage(ohId, ofSize(size + 1)))
        .isEqualTo(OutboundMailboxStore.AddResult.REJECTED_ITEM_TOO_LARGE);
    assertThat(store.addMessage(ohId, ofSize(size)))
        .isEqualTo(OutboundMailboxStore.AddResult.ADDED);
  }
}
