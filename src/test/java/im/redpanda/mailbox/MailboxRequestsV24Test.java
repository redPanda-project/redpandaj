package im.redpanda.mailbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import im.redpanda.core.Command;
import im.redpanda.core.ServerContext;
import im.redpanda.core.StateFormat;
import im.redpanda.crypto.identity.DirectSigner;
import im.redpanda.crypto.identity.TestSpeakers;
import im.redpanda.crypto.proto.CryptoProtoCodec;
import im.redpanda.crypto.proto.SignatureBlock;
import im.redpanda.crypto.suite.Protocol24Suites;
import im.redpanda.crypto.suite.SuiteRegistry;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.NodeId;
import im.redpanda.identity.crypt.SecureRandoms;
import im.redpanda.mailbox.OutboundHandleStore.HandleRecord;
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
import java.util.function.Consumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mapdb.DB;
import org.mapdb.DBMaker;
import org.mapdb.DataInput2;
import org.mapdb.DataOutput2;
import org.mapdb.Serializer;

/** The five signed mailbox requests on protocol 24, signed here as outbound.proto says. */
class MailboxRequestsV24Test {

  private static final KademliaId NODE_ID = new KademliaId();

  private static final SuiteRegistry REGISTRY = Protocol24Suites.registry();

  private final DirectSigner owner = DirectSigner.generate(REGISTRY);
  private final DirectSigner stranger = DirectSigner.generate(REGISTRY);
  private final OhId ohId = OhId.derivedFrom(owner.identity().tlv());

  private final ServerContext node = ServerContext.buildDefaultServerContext();
  private byte[] host;

  private OutboundStore store = OutboundStore.inMemory();
  private OutboundService service;
  private Peer peer;

  @TempDir Path dir;

  @BeforeEach
  void setUp() {
    node.setProtocol24(true);
    node.setSuiteRegistry(REGISTRY);
    TestSpeakers.Node identity = new TestSpeakers().node();
    node.setOwnIdentity(identity.identity());
    host = identity.speaker().fingerprint().bytes();
    service = new OutboundService(store, node);
    connect();
  }

  private void connect() {
    peer = new Peer("127.0.0.1", 12345);
    PeerTestSupport.initWriteBuffer(peer, 64 * 1024);
    PeerTestSupport.writeBuffer(peer).clear();
    peer.setConnected(true);
  }

  @AfterEach
  void tearDown() {
    store.close();
  }

  /** What is signed; a test changes a part of it after the request is built. */
  private final class Signed {
    DirectSigner signer = owner;
    String context;
    byte[] tlv = owner.identity().tlv();
    int tlvLength = tlv.length;
    byte[] hostFingerprint = host;
    OhId id = ohId;
    long timestamp = System.currentTimeMillis();
    byte[] nonce = SecureRandoms.randomBytes(16);
    int nonceLength = nonce.length;
    byte[] fields;

    Signed(String context, int fieldBytes, Consumer<ByteBuffer> writer) {
      this.context = context;
      ByteBuffer buffer = ByteBuffer.allocate(fieldBytes);
      writer.accept(buffer);
      fields = buffer.array();
    }

    SignatureBlock sign() {
      ByteBuffer message =
          ByteBuffer.allocate(
              2 + tlv.length + hostFingerprint.length + 20 + 8 + 1 + nonce.length + fields.length);
      message.putShort((short) tlvLength).put(tlv).put(hostFingerprint).put(id.toBytes());
      message.putLong(timestamp).put((byte) nonceLength).put(nonce).put(fields);
      return CryptoProtoCodec.toProto(
          signer.sign(context.getBytes(StandardCharsets.US_ASCII), message.array()));
    }
  }

  private final long expires = System.currentTimeMillis() + 3_600_000;

  private Signed registering() {
    return new Signed("mailbox register", 8, fields -> fields.putLong(expires));
  }

  private Signed fetching() {
    return new Signed("mailbox fetch", 12, fields -> fields.putInt(10).putLong(1));
  }

  private Signed acking() {
    return new Signed("mailbox ack", 8, fields -> fields.putLong(1));
  }

  private Signed revoking() {
    return new Signed("mailbox revoke", 0, fields -> {});
  }

  private Signed subscribing() {
    return new Signed("mailbox subscribe", 0, fields -> {});
  }

  /** The request of an untouched {@link Signed}, carrying the given signature. */
  private RegisterOhRequest.Builder register(Signed values, SignatureBlock signature) {
    return RegisterOhRequest.newBuilder()
        .setOhId(values.id.toByteString())
        .addAllAuthKeys(owner.identity().toProto())
        .setRequestedExpiresAt(expires)
        .setTimestampMs(values.timestamp)
        .setNonce(ByteString.copyFrom(values.nonce))
        .setAuthSignature(signature);
  }

  private FetchRequest.Builder fetch(Signed values, SignatureBlock signature) {
    return FetchRequest.newBuilder()
        .setOhId(values.id.toByteString())
        .setLimit(10)
        .setCursor(1)
        .setTimestampMs(values.timestamp)
        .setNonce(ByteString.copyFrom(values.nonce))
        .setAuthSignature(signature);
  }

  private AckFetchRequest.Builder ack(Signed values, SignatureBlock signature) {
    return AckFetchRequest.newBuilder()
        .setOhId(values.id.toByteString())
        .setAckedSequenceId(1)
        .setTimestampMs(values.timestamp)
        .setNonce(ByteString.copyFrom(values.nonce))
        .setAuthSignature(signature);
  }

  private RevokeOhRequest.Builder revoke(Signed values, SignatureBlock signature) {
    return RevokeOhRequest.newBuilder()
        .setOhId(values.id.toByteString())
        .setTimestampMs(values.timestamp)
        .setNonce(ByteString.copyFrom(values.nonce))
        .setAuthSignature(signature);
  }

  private SubscribeRequest.Builder subscribe(Signed values, SignatureBlock signature) {
    return SubscribeRequest.newBuilder()
        .setOhId(values.id.toByteString())
        .setTimestampMs(values.timestamp)
        .setNonce(ByteString.copyFrom(values.nonce))
        .setAuthSignature(signature);
  }

  private Status send(Message request) throws InvalidProtocolBufferException {
    if (request instanceof RegisterOhRequest register) {
      service.handleRegister(peer, register);
      return RegisterOhResponse.parseFrom(answer(Command.OUTBOUND_REGISTER_OH_RES)).getStatus();
    }
    if (request instanceof FetchRequest fetch) {
      service.handleFetch(peer, fetch);
      return FetchResponse.parseFrom(answer(Command.OUTBOUND_FETCH_RES)).getStatus();
    }
    if (request instanceof AckFetchRequest ack) {
      service.handleAckFetch(peer, ack);
      return AckFetchResponse.parseFrom(answer(Command.OUTBOUND_ACK_FETCH_RES)).getStatus();
    }
    if (request instanceof RevokeOhRequest revoke) {
      service.handleRevoke(peer, revoke);
      return RevokeOhResponse.parseFrom(answer(Command.OUTBOUND_REVOKE_OH_RES)).getStatus();
    }
    service.handleSubscribe(peer, (SubscribeRequest) request);
    return SubscribeResponse.parseFrom(answer(Command.OUTBOUND_SUBSCRIBE_RES)).getStatus();
  }

  /** The body of the next answer; it may come from the thread of the writer. */
  private byte[] answer(byte command) {
    ByteBuffer buffer = PeerTestSupport.writeBuffer(peer);
    long deadline = System.nanoTime() + 10_000_000_000L;
    // no lane is left once the answers are queued
    while (service.openAnswerLanes() > 0) {
      assertThat(System.nanoTime()).as("an answer").isLessThan(deadline);
      Thread.onSpinWait();
    }
    buffer.flip();
    assertThat(buffer.get()).isEqualTo(command);
    byte[] body = new byte[buffer.getInt()];
    buffer.get(body);
    buffer.compact();
    return body;
  }

  private Status registerOwner() throws InvalidProtocolBufferException {
    Signed values = registering();
    return send(register(values, values.sign()).build());
  }

  @Test
  void eachRequestIsAccepted() throws Exception {
    assertThat(registerOwner()).isEqualTo(Status.OK);
    assertThat(service.depositMessage(ohId, new byte[] {7}))
        .isEqualTo(OutboundService.DepositResult.DEPOSITED);
    Signed fetch = fetching();
    assertThat(send(fetch(fetch, fetch.sign()).build())).isEqualTo(Status.OK);
    Signed subscribe = subscribing();
    assertThat(send(subscribe(subscribe, subscribe.sign()).build())).isEqualTo(Status.OK);
    Signed ack = acking();
    assertThat(send(ack(ack, ack.sign()).build())).isEqualTo(Status.OK);
    assertThat(store.mailbox().fetchMessages(ohId, 10)).isEmpty();
    Signed revoke = revoking();
    assertThat(send(revoke(revoke, revoke.sign()).build())).isEqualTo(Status.OK);
    assertThat(store.handles().get(ohId)).isNull();
  }

  @Test
  void theFieldsOfProtocol23AreIgnored() throws Exception {
    Signed values = registering();
    assertThat(
            send(
                register(values, values.sign())
                    .setOhAuthPublicKey(ByteString.copyFrom(new byte[] {1}))
                    .setSignature(ByteString.copyFrom(new byte[] {2}))
                    .setOwnerSignature(ByteString.copyFrom(new byte[] {3}))
                    .build()))
        .isEqualTo(Status.OK);
    assertThat(store.handles().get(ohId).getOhAuthPublicKey()).isNull();
  }

  private void assertRefused(Consumer<Signed> change) throws InvalidProtocolBufferException {
    Signed[] all = {registering(), fetching(), acking(), revoking(), subscribing()};
    for (Signed values : all) {
      // each on a connection of its own, so no limit is reached
      connect();
      // the request carries the values as they were, the signature covers the changed ones
      Signed asSent = new Signed(values.context, 0, fields -> {});
      asSent.timestamp = values.timestamp;
      asSent.nonce = values.nonce;
      change.accept(values);
      SignatureBlock signature = values.sign();
      Message request =
          switch (asSent.context) {
            case "mailbox register" -> register(asSent, signature).build();
            case "mailbox fetch" -> fetch(asSent, signature).build();
            case "mailbox ack" -> ack(asSent, signature).build();
            case "mailbox revoke" -> revoke(asSent, signature).build();
            default -> subscribe(asSent, signature).build();
          };
      assertThat(send(request)).as(asSent.context).isEqualTo(Status.INVALID_SIGNATURE);
    }
  }

  @Test
  void everyPartOfTheSignedMessageCounts() throws Exception {
    assertThat(registerOwner()).isEqualTo(Status.OK);
    HandleRecord stored = store.handles().get(ohId);

    assertRefused(values -> values.tlv = stranger.identity().tlv());
    assertRefused(values -> values.tlvLength++);
    assertRefused(values -> values.hostFingerprint = new byte[32]);
    assertRefused(values -> values.id = OhId.derivedFrom(stranger.identity().tlv()));
    assertRefused(values -> values.timestamp++);
    assertRefused(values -> values.nonce = SecureRandoms.randomBytes(16));
    assertRefused(values -> values.nonceLength--);
    assertRefused(values -> values.context = "dht record");
    assertRefused(values -> values.signer = stranger);
    assertThat(store.handles().get(ohId)).isSameAs(stored);
  }

  @Test
  void theFieldsOfEachRequestCount() throws Exception {
    assertThat(registerOwner()).isEqualTo(Status.OK);

    Signed register = registering();
    assertThat(send(register(register, register.sign()).setRequestedExpiresAt(expires + 1).build()))
        .isEqualTo(Status.INVALID_SIGNATURE);
    Signed fetch = fetching();
    SignatureBlock signature = fetch.sign();
    assertThat(send(fetch(fetch, signature).setLimit(11).build()))
        .isEqualTo(Status.INVALID_SIGNATURE);
    assertThat(send(fetch(fetch, signature).setCursor(2).build()))
        .isEqualTo(Status.INVALID_SIGNATURE);
    Signed ack = acking();
    assertThat(send(ack(ack, ack.sign()).setAckedSequenceId(2).build()))
        .isEqualTo(Status.INVALID_SIGNATURE);
  }

  @Test
  void theSignatureOfAnotherRequestDoesNotCount() throws Exception {
    assertThat(registerOwner()).isEqualTo(Status.OK);
    // the same message but for the context
    Signed subscribe = subscribing();
    assertThat(send(revoke(subscribe, subscribe.sign()).build()))
        .isEqualTo(Status.INVALID_SIGNATURE);
    assertThat(store.handles().get(ohId)).isNotNull();
  }

  @Test
  void theKeysAndTheirIdAreCheckedBeforeTheSignature() throws Exception {
    Signed values = registering();
    values.id = OhId.derivedFrom(stranger.identity().tlv());
    assertThat(send(register(values, SignatureBlock.getDefaultInstance()).build()))
        .isEqualTo(Status.OH_ID_MISMATCH);
    Signed keys = registering();
    assertThat(send(register(keys, keys.sign()).clearAuthKeys().build()))
        .isEqualTo(Status.BAD_REQUEST);
    assertThat(store.handles().count()).isZero();
  }

  @Test
  void aRequestIsAcceptedOnce() throws Exception {
    Signed values = registering();
    RegisterOhRequest request = register(values, values.sign()).build();
    assertThat(send(request)).isEqualTo(Status.OK);
    assertThat(send(request)).isEqualTo(Status.REPLAY);
  }

  @Test
  void withoutAPublishedIdentityNothingIsStored() throws Exception {
    node.setOwnIdentity(null);
    assertThat(registerOwner()).isEqualTo(Status.RATE_LIMIT);
    assertThat(store.handles().count()).isZero();
  }

  @Test
  void theLimitsComeBeforeTheKeysAndTheSignature() throws Exception {
    assertThat(registerOwner()).isEqualTo(Status.OK);
    Status status = null;
    for (int i = 0; i < MailboxLimits.FETCH_PER_CONNECTION_BURST * 2; i++) {
      Signed fetch = fetching();
      status = send(fetch(fetch, SignatureBlock.getDefaultInstance()).build());
      if (status == Status.RATE_LIMIT) {
        break;
      }
    }
    assertThat(status).isEqualTo(Status.RATE_LIMIT);

    for (int i = 0; i < MailboxLimits.REGISTER_LIMIT_PER_WINDOW; i++) {
      Signed values = registering();
      status = send(register(values, values.sign()).clearAuthKeys().build());
    }
    assertThat(status).isEqualTo(Status.RATE_LIMIT);
  }

  @Test
  void aSignatureOfProtocol23DoesNotCountAndTheReverse() throws Exception {
    NodeId key = NodeId.generateWithSimpleKey();
    long now = System.currentTimeMillis();
    byte[] nonce = SecureRandoms.randomBytes(16);
    ByteBuffer bytes = ByteBuffer.allocate(2 + 20 + 16 + nonce.length);
    bytes.put(OutboundAuth.SIGNING_VERSION_ED25519).put(Command.OUTBOUND_REGISTER_OH_REQ);
    ohId.writeTo(bytes);
    bytes.putLong(expires).putLong(now).put(nonce);
    RegisterOhRequest old =
        RegisterOhRequest.newBuilder()
            .setOhId(ohId.toByteString())
            .setOhAuthPublicKey(ByteString.copyFrom(key.getVerifyKeyBytes()))
            .setRequestedExpiresAt(expires)
            .setTimestampMs(now)
            .setNonce(ByteString.copyFrom(nonce))
            .setSignature(ByteString.copyFrom(key.sign(bytes.array())))
            .build();
    assertThat(send(old)).isEqualTo(Status.BAD_REQUEST);
    assertThat(send(old.toBuilder().addAllAuthKeys(owner.identity().toProto()).build()))
        .isEqualTo(Status.INVALID_SIGNATURE);

    service = new OutboundService(store, NODE_ID);
    Signed values = registering();
    // no auth key of protocol 23, so no id is derived from it
    assertThat(send(register(values, values.sign()).build())).isEqualTo(Status.OH_ID_MISMATCH);
    assertThat(store.handles().count()).isZero();
    MailboxOwner plain = MailboxOwner.of(key);
    ByteBuffer own = ByteBuffer.allocate(2 + 20 + 16 + nonce.length);
    own.put(OutboundAuth.SIGNING_VERSION_ED25519).put(Command.OUTBOUND_REGISTER_OH_REQ);
    plain.ohId().writeTo(own);
    own.putLong(expires).putLong(now).put(nonce);
    assertThat(
            send(
                old.toBuilder()
                    .setOhId(plain.ohId().toByteString())
                    .setSignature(ByteString.copyFrom(key.sign(own.array())))
                    .setOwnerSignature(ByteString.copyFrom(plain.ownerSignature(NODE_ID, expires)))
                    .build()))
        .isEqualTo(Status.OK);
  }

  private String path() {
    return dir.resolve("o.mapdb").toString();
  }

  private void reopen(boolean protocol24) {
    store.close();
    store = OutboundStore.fileBacked(path());
    service = protocol24 ? new OutboundService(store, node) : new OutboundService(store, NODE_ID);
  }

  private void assertNotRegistered(OhId id) throws InvalidProtocolBufferException {
    Signed fetch = fetching();
    fetch.id = id;
    assertThat(send(fetch(fetch, fetch.sign()).build())).isEqualTo(Status.NOT_FOUND);
    Signed ack = acking();
    ack.id = id;
    assertThat(send(ack(ack, ack.sign()).build())).isEqualTo(Status.NOT_FOUND);
    Signed revoke = revoking();
    revoke.id = id;
    assertThat(send(revoke(revoke, revoke.sign()).build())).isEqualTo(Status.NOT_FOUND);
    Signed subscribe = subscribing();
    subscribe.id = id;
    assertThat(send(subscribe(subscribe, subscribe.sign()).build())).isEqualTo(Status.NOT_FOUND);
    assertThat(service.depositMessage(id, new byte[] {1}))
        .isEqualTo(OutboundService.DepositResult.NOT_FOUND);
  }

  @Test
  void aRecordCountsOnItsOwnProtocolOnlyAndSurvivesTheOther() throws Exception {
    OhId old = OhId.fromBytes(NodeId.generateWithSimpleKey().getKademliaId().getBytes());
    reopen(true);
    assertThat(registerOwner()).isEqualTo(Status.OK);
    store
        .handles()
        .put(
            old,
            new HandleRecord(
                new byte[32], 0, Long.MAX_VALUE, new byte[64], Long.MAX_VALUE, NODE_ID.getBytes()));
    assertNotRegistered(old);

    reopen(false);
    assertNotRegistered(ohId);
    long now = System.currentTimeMillis();
    assertThat(store.handles().listActiveOhIds(now, false, NODE_ID)).containsExactly(old);
    assertThat(store.handles().listActiveOhIds(now, true, NODE_ID)).containsExactly(ohId);

    reopen(true);
    Signed fetch = fetching();
    assertThat(send(fetch(fetch, fetch.sign()).build())).isEqualTo(Status.OK);
  }

  @Test
  void theRecordOfProtocol23KeepsItsJson() {
    assertThat(
            new String(
                new HandleRecord(new byte[] {1, 2, 3}, 4, 5).toJsonBytes(), StandardCharsets.UTF_8))
        .isEqualTo("{\"ohAuthPublicKey\":\"AQID\",\"createdAtMs\":4,\"expiresAtMs\":5}");
  }

  @Test
  void aRecordHasExactlyOneKindOfKey() {
    for (String keys :
        new String[] {
          "", "\"ohAuthPublicKey\":\"AQID\",\"authKeys\":\"AQID\",", "\"authKeys\":[\"AQID\"],"
        }) {
      byte[] json =
          ("{" + keys + "\"createdAtMs\":4,\"expiresAtMs\":5}").getBytes(StandardCharsets.UTF_8);
      assertThatThrownBy(() -> HandleRecord.fromJsonBytes(json)).isInstanceOf(IOException.class);
    }
  }

  /** The read routine of the version before records with a key set. */
  private static HandleRecord readBefore(byte[] bytes) throws IOException {
    final JsonObject json;
    try {
      json = JsonParser.parseString(new String(bytes, StandardCharsets.UTF_8)).getAsJsonObject();
    } catch (RuntimeException e) {
      throw new IOException("handle record is not a JSON object", e);
    }
    byte[] authKey = StateFormat.optBase64(json, "ohAuthPublicKey");
    if (authKey == null) {
      throw new IOException("handle record without an ohAuthPublicKey");
    }
    if (!json.has("createdAtMs") || !json.has("expiresAtMs")) {
      throw new IOException("handle record without its timestamps");
    }
    return new HandleRecord(
        authKey,
        StateFormat.optLong(json, "createdAtMs", 0L),
        StateFormat.optLong(json, "expiresAtMs", 0L));
  }

  /** The serializer of the handle records before, over {@link #readBefore}. */
  private static final Serializer<HandleRecord> SERIALIZER_BEFORE =
      new Serializer<>() {
        @Override
        public void serialize(DataOutput2 out, HandleRecord value) throws IOException {
          Serializer.BYTE_ARRAY.serialize(out, value.toJsonBytes());
        }

        @Override
        public HandleRecord deserialize(DataInput2 in, int available) throws IOException {
          try {
            return readBefore(Serializer.BYTE_ARRAY.deserialize(in, available));
          } catch (Throwable e) {
            return OutboundHandleStore.UNREADABLE;
          }
        }
      };

  @Test
  void theReadRoutineBeforeKeepsARecordWithAKeySet() throws Exception {
    reopen(true);
    assertThat(registerOwner()).isEqualTo(Status.OK);
    store.close();

    DB db = DBMaker.fileDB(path()).transactionEnable().make();
    OutboundHandleStore before =
        new OutboundHandleStore(
            OutboundStore.inMemory(),
            db.hashMap("handlesV2", Serializer.STRING, SERIALIZER_BEFORE).createOrOpen());
    assertThat(before.get(ohId)).isNull();
    assertThat(before.unreadableCount()).isEqualTo(1);
    // what the cleanup asks before it removes anything
    assertThat(before.expiredKeysBefore(Long.MAX_VALUE)).isEmpty();
    assertThat(before.keptUnreadable(ohId.toHex())).isTrue();
    db.commit();
    db.close();

    store = OutboundStore.fileBacked(path());
    assertThat(store.handles().get(ohId).isOfProtocol24()).isTrue();
  }
}
