package im.redpanda.mailbox;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.ByteString;
import im.redpanda.core.Command;
import im.redpanda.identity.KademliaId;
import im.redpanda.outbound.v1.AckFetchRequest;
import im.redpanda.outbound.v1.AckFetchResponse;
import im.redpanda.outbound.v1.FetchRequest;
import im.redpanda.outbound.v1.FetchResponse;
import im.redpanda.outbound.v1.RegisterOhRequest;
import im.redpanda.outbound.v1.RegisterOhResponse;
import im.redpanda.outbound.v1.RevokeOhRequest;
import im.redpanda.outbound.v1.RevokeOhResponse;
import im.redpanda.outbound.v1.Status;
import im.redpanda.outbound.v1.SubscribeRequest;
import im.redpanda.outbound.v1.SubscribeResponse;
import im.redpanda.testutil.MailboxOwner;
import im.redpanda.transport.Peer;
import im.redpanda.transport.PeerTestSupport;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.HexFormat;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Lock;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mapdb.DB;
import org.mapdb.DBMaker;
import org.mapdb.DataInput2;
import org.mapdb.DataOutput2;
import org.mapdb.Serializer;

/**
 * A store file whose handle record has the three fields {@code ohAuthPublicKey}, {@code
 * createdAtMs} and {@code expiresAtMs} and no owner signature.
 */
class StoredHandleFileTest {

  private static final SecureRandom RANDOM = new SecureRandom();

  /**
   * The value format of the handle map: the JSON bytes as a length-prefixed array. A serializer of
   * its own, so that the map catalog names none, as in a file of the node.
   */
  private static final Serializer<byte[]> RAW_JSON =
      new Serializer<>() {
        @Override
        public void serialize(DataOutput2 out, byte[] value) throws IOException {
          Serializer.BYTE_ARRAY.serialize(out, value);
        }

        @Override
        public byte[] deserialize(DataInput2 in, int available) throws IOException {
          return Serializer.BYTE_ARRAY.deserialize(in, available);
        }
      };

  private final MailboxOwner owner = MailboxOwner.create();
  private final KademliaId nodeId = new KademliaId();
  private byte[] id = random(OhId.GARLIC_BYTES);
  private OhId ohId = OhId.fromBytes(id);

  @Test
  void aHandleUnderItsDerivedIdIsRegisteredAgainAndKeepsItsItems(@TempDir Path directory)
      throws Exception {
    ohId = owner.ohId();
    ByteBuffer bytes = ByteBuffer.allocate(ohId.length());
    ohId.writeTo(bytes);
    id = bytes.array();
    String path = directory.resolve("outbound.mapdb").toString();
    writeFile(path);
    OutboundStore store = OutboundStore.fileBacked(path);
    try {
      OutboundService service = new OutboundService(store, nodeId);
      assertThat(service.depositMessage(ohId, new byte[] {1}))
          .isEqualTo(OutboundService.DepositResult.DEPOSITED);
      assertThat(fetch(service).getStatus()).isEqualTo(Status.NOT_FOUND);

      assertThat(register(service, owner)).isEqualTo(Status.OK);
      assertThat(fetch(service).getItemsCount()).isEqualTo(1);
      assertThat(subscribe(service, peer())).isEqualTo(Status.OK);
    } finally {
      store.close();
    }

    OutboundStore reopened = OutboundStore.fileBacked(path);
    try {
      assertThat(fetch(new OutboundService(reopened, nodeId)).getItemsCount()).isEqualTo(1);
      assertThat(reopened.handles().listActiveOhIds(System.currentTimeMillis(), false, nodeId))
          .containsExactly(ohId);
    } finally {
      reopened.close();
    }
  }

  @Test
  void aHandleUnderAnotherIdIsServedAndCannotBeRegistered(@TempDir Path directory)
      throws Exception {
    String path = directory.resolve("outbound.mapdb").toString();
    writeFile(path);
    OutboundStore store = OutboundStore.fileBacked(path);
    try {
      OutboundService service = new OutboundService(store, nodeId);

      Peer subscriber = peer();
      assertThat(subscribe(service, subscriber)).isEqualTo(Status.OK);
      PeerTestSupport.writeBuffer(subscriber).clear();
      assertThat(service.depositMessage(ohId, new byte[] {1}))
          .isEqualTo(OutboundService.DepositResult.DEPOSITED);
      assertThat(PeerTestSupport.writeBuffer(subscriber).position()).isPositive();

      FetchResponse fetched = fetch(service);
      assertThat(fetched.getStatus()).isEqualTo(Status.OK);
      assertThat(fetched.getItemsCount()).isEqualTo(1);
      assertThat(ack(service, fetched.getNextCursor())).isEqualTo(Status.OK);
      assertThat(fetch(service).getItemsCount()).isZero();

      assertThat(register(service, owner)).isEqualTo(Status.OH_ID_MISMATCH);
      assertThat(register(service, MailboxOwner.create())).isEqualTo(Status.OH_ID_MISMATCH);
      assertThat(store.handles().listActiveOhIds(System.currentTimeMillis(), false, nodeId))
          .isEmpty();

      assertThat(revoke(service)).isEqualTo(Status.OK);
      assertThat(store.handles().get(ohId)).isNull();
    } finally {
      store.close();
    }
  }

  private void writeFile(String path) {
    long now = System.currentTimeMillis();
    String json =
        "{\"ohAuthPublicKey\":\""
            + Base64.getEncoder().encodeToString(owner.publicKey())
            + "\",\"createdAtMs\":"
            + now
            + ",\"expiresAtMs\":"
            + (now + 3_600_000)
            + "}";
    DB db = DBMaker.fileDB(path).transactionEnable().make();
    try {
      db.hashMap("handlesV2", Serializer.STRING, RAW_JSON)
          .createOrOpen()
          .put(HexFormat.of().formatHex(id), json.getBytes(StandardCharsets.UTF_8));
      db.commit();
    } finally {
      db.close();
    }
  }

  private Status register(OutboundService service, MailboxOwner key) throws Exception {
    long now = System.currentTimeMillis();
    long expires = now + 60_000;
    byte[] nonce = random(16);
    ByteBuffer body = body(Command.OUTBOUND_REGISTER_OH_REQ, 8 + 8 + nonce.length);
    body.putLong(expires).putLong(now).put(nonce);
    Peer peer = peer();
    service.handleRegister(
        peer,
        RegisterOhRequest.newBuilder()
            .setOhId(ohId.toByteString())
            .setOhAuthPublicKey(ByteString.copyFrom(key.publicKey()))
            .setRequestedExpiresAt(expires)
            .setTimestampMs(now)
            .setNonce(ByteString.copyFrom(nonce))
            .setSignature(ByteString.copyFrom(key.sign(body.array())))
            .setOwnerSignature(ByteString.copyFrom(key.ownerSignature(nodeId, expires)))
            .build());
    return RegisterOhResponse.parseFrom(response(peer)).getStatus();
  }

  private FetchResponse fetch(OutboundService service) throws Exception {
    long now = System.currentTimeMillis();
    byte[] nonce = random(16);
    ByteBuffer body = body(Command.OUTBOUND_FETCH_REQ, 8 + nonce.length + 4 + 8);
    body.putLong(now).put(nonce).putInt(10).putLong(0);
    Peer peer = peer();
    service.handleFetch(
        peer,
        FetchRequest.newBuilder()
            .setOhId(ohId.toByteString())
            .setLimit(10)
            .setTimestampMs(now)
            .setNonce(ByteString.copyFrom(nonce))
            .setSignature(ByteString.copyFrom(owner.sign(body.array())))
            .build());
    return FetchResponse.parseFrom(response(peer));
  }

  private Status ack(OutboundService service, long sequence) throws Exception {
    long now = System.currentTimeMillis();
    byte[] nonce = random(16);
    ByteBuffer body = body(Command.OUTBOUND_ACK_FETCH_REQ, 8 + 8 + nonce.length);
    body.putLong(sequence).putLong(now).put(nonce);
    Peer peer = peer();
    service.handleAckFetch(
        peer,
        AckFetchRequest.newBuilder()
            .setOhId(ohId.toByteString())
            .setAckedSequenceId(sequence)
            .setTimestampMs(now)
            .setNonce(ByteString.copyFrom(nonce))
            .setSignature(ByteString.copyFrom(owner.sign(body.array())))
            .build());
    return AckFetchResponse.parseFrom(response(peer)).getStatus();
  }

  private Status subscribe(OutboundService service, Peer peer) throws Exception {
    long now = System.currentTimeMillis();
    byte[] nonce = random(16);
    ByteBuffer body = body(Command.OUTBOUND_SUBSCRIBE_REQ, 8 + nonce.length);
    body.putLong(now).put(nonce);
    service.handleSubscribe(
        peer,
        SubscribeRequest.newBuilder()
            .setOhId(ohId.toByteString())
            .setTimestampMs(now)
            .setNonce(ByteString.copyFrom(nonce))
            .setSignature(ByteString.copyFrom(owner.sign(body.array())))
            .build());
    return SubscribeResponse.parseFrom(response(peer)).getStatus();
  }

  private Status revoke(OutboundService service) throws Exception {
    long now = System.currentTimeMillis();
    byte[] nonce = random(16);
    ByteBuffer body = body(Command.OUTBOUND_REVOKE_OH_REQ, 8 + nonce.length);
    body.putLong(now).put(nonce);
    Peer peer = peer();
    service.handleRevoke(
        peer,
        RevokeOhRequest.newBuilder()
            .setOhId(ohId.toByteString())
            .setTimestampMs(now)
            .setNonce(ByteString.copyFrom(nonce))
            .setSignature(ByteString.copyFrom(owner.sign(body.array())))
            .build());
    return RevokeOhResponse.parseFrom(response(peer)).getStatus();
  }

  private ByteBuffer body(byte command, int rest) {
    ByteBuffer buffer = ByteBuffer.allocate(2 + ohId.length() + rest);
    buffer.put(OutboundAuth.SIGNING_VERSION_ED25519).put(command);
    ohId.writeTo(buffer);
    return buffer;
  }

  private static byte[] random(int length) {
    byte[] bytes = new byte[length];
    RANDOM.nextBytes(bytes);
    return bytes;
  }

  private static Peer peer() {
    Peer peer = new Peer("127.0.0.1", 30_000);
    PeerTestSupport.initWriteBuffer(peer, 8192);
    PeerTestSupport.writeBuffer(peer).clear();
    peer.setConnected(true);
    return peer;
  }

  private static int written(Peer peer) {
    Lock lock = PeerTestSupport.writeBufferLock(peer);
    lock.lock();
    try {
      return PeerTestSupport.writeBuffer(peer).position();
    } finally {
      lock.unlock();
    }
  }

  /** An answer of a file-backed store may be written only once its change is durable. */
  private static byte[] response(Peer peer) throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    ByteBuffer buffer = PeerTestSupport.writeBuffer(peer);
    while (written(peer) == 0) {
      assertThat(System.nanoTime() - deadline).as("no answer").isNegative();
      Thread.sleep(5);
    }
    buffer.flip();
    buffer.get();
    byte[] payload = new byte[buffer.getInt()];
    buffer.get(payload);
    return payload;
  }
}
