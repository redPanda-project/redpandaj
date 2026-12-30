package im.redpanda.mailbox;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import im.redpanda.core.Command;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.NodeId;
import im.redpanda.outbound.v1.FetchRequest;
import im.redpanda.outbound.v1.FetchResponse;
import im.redpanda.outbound.v1.RegisterOhRequest;
import im.redpanda.testutil.MailboxOwner;
import im.redpanda.transport.Peer;
import im.redpanda.transport.PeerTestSupport;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.LongStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** The limit a connection sets on the length of a FetchResponse. */
class OutboundFetchLengthTest {

  private static final KademliaId NODE_ID = new KademliaId();

  private final OutboundService service = new OutboundService(OutboundStore.inMemory(), NODE_ID);
  private final NodeId mailbox = NodeId.generateWithSimpleKey();
  private final OhId ohId = MailboxOwner.of(mailbox).ohId();
  private final List<byte[]> sent = new ArrayList<>();
  private int limit = Integer.MAX_VALUE;

  private final Peer peer =
      new Peer("127.0.0.1", 1) {
        @Override
        public boolean enqueueFrame(byte command, byte[] payload) {
          return sent.add(payload);
        }

        @Override
        public int maxFetchResponseBytes() {
          return limit;
        }
      };

  @Test
  void atLeastOneItemGoesIntoAnAnswer() throws Exception {
    fill(3, 1_000);
    limit = 1;

    assertThat(fetch().getItemsCount()).isOne();
    assertThat(fetch().getNextCursor()).isEqualTo(1);
  }

  @ParameterizedTest
  @ValueSource(ints = {2_200, 3_300, 10_000})
  void anAnswerStaysWithinTheLimit(int bytes) throws Exception {
    fill(10, 1_000);
    int all = fetch().getSerializedSize();
    limit = bytes;

    FetchResponse response = fetch();

    assertThat(response.getSerializedSize()).isLessThanOrEqualTo(bytes);
    assertThat(response.getItemsCount()).isPositive().isLessThanOrEqualTo(10);
    assertThat(response.getNextCursor()).isEqualTo(response.getItemsCount());
    if (bytes > all) {
      assertThat(response.getItemsCount()).isEqualTo(10);
    }
  }

  /**
   * On a real connection buffer. An answer larger than the buffer is never sent, and the client
   * asks for the same items for ever.
   */
  @Test
  void aMailboxLargerThanTheWriteBufferIsReadInParts() throws Exception {
    fill(20, 60_000);
    Peer connection = new Peer("127.0.0.1", 2);
    ByteBuffer buffer = PeerTestSupport.initWriteBuffer(connection);

    long cursor = 0;
    List<Long> read = new ArrayList<>();
    while (read.size() < 20) {
      request(connection, cursor);
      buffer.flip();
      assertThat(buffer.remaining()).as("an answer after item %d", cursor).isPositive();
      assertThat(buffer.get()).isEqualTo(Command.OUTBOUND_FETCH_RES);
      byte[] body = new byte[buffer.getInt()];
      buffer.get(body);
      assertThat(buffer.hasRemaining()).isFalse();
      buffer.clear();
      FetchResponse response = FetchResponse.parseFrom(body);
      assertThat(response.getItemsCount()).isPositive();
      response.getItemsList().forEach(item -> read.add(item.getSequenceId()));
      cursor = response.getNextCursor();
    }

    assertThat(read)
        .as("every item once and in order")
        .isEqualTo(LongStream.rangeClosed(1, 20).boxed().toList());
  }

  @Test
  void theStoreReadsNoFurtherThanTheFirstItemAboveTheLength() {
    OutboundStore store = OutboundStore.inMemory();
    OutboundService deposits = new OutboundService(store, NODE_ID);
    store
        .handles()
        .put(ohId, new OutboundHandleStore.HandleRecord(new byte[32], 0, Long.MAX_VALUE));
    for (int i = 0; i < 10; i++) {
      deposits.depositMessage(ohId, new byte[1_000]);
    }

    assertThat(store.mailbox().fetchMessages(ohId, 100, 0, 2_500)).hasSize(3);
    assertThat(store.mailbox().fetchMessages(ohId, 100, 0, Integer.MAX_VALUE)).hasSize(10);
  }

  private void fill(int items, int length) {
    long now = System.currentTimeMillis();
    byte[] nonce = new byte[16];
    ByteBuffer signed = signing(Command.OUTBOUND_REGISTER_OH_REQ, 8 + 8 + nonce.length);
    signed.putLong(now + 3_600_000).putLong(now).put(nonce);
    service.handleRegister(
        peer,
        RegisterOhRequest.newBuilder()
            .setOhId(ohId.toByteString())
            .setOhAuthPublicKey(ByteString.copyFrom(mailbox.getVerifyKeyBytes()))
            .setRequestedExpiresAt(now + 3_600_000)
            .setTimestampMs(now)
            .setNonce(ByteString.copyFrom(nonce))
            .setSignature(ByteString.copyFrom(mailbox.sign(signed.array())))
            .setOwnerSignature(
                ByteString.copyFrom(
                    MailboxOwner.of(mailbox).ownerSignature(NODE_ID, now + 3_600_000)))
            .build());
    for (int i = 0; i < items; i++) {
      service.depositMessage(ohId, new byte[length]);
    }
  }

  private byte nonces;

  private FetchResponse fetch() throws InvalidProtocolBufferException {
    request(peer, 0);
    return FetchResponse.parseFrom(sent.getLast());
  }

  private void request(Peer from, long cursor) {
    long now = System.currentTimeMillis();
    byte[] nonce = new byte[16];
    nonce[0] = ++nonces;
    ByteBuffer signed = signing(Command.OUTBOUND_FETCH_REQ, 8 + nonce.length + 4 + 8);
    signed.putLong(now).put(nonce).putInt(100).putLong(cursor);
    service.handleFetch(
        from,
        FetchRequest.newBuilder()
            .setOhId(ohId.toByteString())
            .setTimestampMs(now)
            .setNonce(ByteString.copyFrom(nonce))
            .setLimit(100)
            .setCursor(cursor)
            .setSignature(ByteString.copyFrom(mailbox.sign(signed.array())))
            .build());
  }

  private ByteBuffer signing(byte command, int length) {
    ByteBuffer buffer = ByteBuffer.allocate(2 + ohId.length() + length);
    buffer.put(OutboundAuth.SIGNING_VERSION_ED25519).put(command);
    ohId.writeTo(buffer);
    return buffer;
  }
}
