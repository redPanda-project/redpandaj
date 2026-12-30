package im.redpanda.mailbox;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.ByteString;
import im.redpanda.core.Command;
import im.redpanda.core.ServerContext;
import im.redpanda.dht.KadContent;
import im.redpanda.identity.KademliaId;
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
import java.nio.ByteBuffer;
import java.security.SecureRandom;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/** The mailbox id is derived from its auth key and the owner signs for the hosting node. */
class DerivedMailboxIdTest {

  private static final SecureRandom RANDOM = new SecureRandom();

  private final KademliaId nodeId = new KademliaId();
  private final OutboundStore store = OutboundStore.inMemory();
  private OutboundService service = new OutboundService(store, nodeId);
  private final AtomicInteger port = new AtomicInteger(20_000);

  @Test
  void registerAcceptsTheDerivedIdWithAnOwnerSignature() throws Exception {
    MailboxOwner owner = MailboxOwner.create();
    long expires = System.currentTimeMillis() + 60_000;

    assertThat(register(owner, owner.ohId(), expires, owner.ownerSignature(nodeId, expires)))
        .isEqualTo(Status.OK);
    assertThat(store.handles().get(owner.ohId())).isNotNull();
    // renewal under the same id
    assertThat(register(owner, owner.ohId(), expires, owner.ownerSignature(nodeId, expires)))
        .isEqualTo(Status.OK);
  }

  @Test
  void theServiceOfANodeChecksTheOwnerSignatureForItsNodeId() throws Exception {
    ServerContext context = ServerContext.buildDefaultServerContext();
    service = new OutboundService(store, context);
    MailboxOwner owner = MailboxOwner.create();
    long expires = System.currentTimeMillis() + 60_000;

    byte[] signature = owner.ownerSignature(context.getOwnNodeId(), expires);
    assertThat(register(owner, owner.ohId(), expires, signature)).isEqualTo(Status.OK);
  }

  @Test
  void registerRequiresTheIdDerivedFromTheAuthKey() throws Exception {
    MailboxOwner owner = MailboxOwner.create();
    OhId other = randomOhId();
    long expires = System.currentTimeMillis() + 60_000;

    assertThat(register(owner, other, expires, owner.ownerSignature(nodeId, expires)))
        .isEqualTo(Status.OH_ID_MISMATCH);
    assertThat(store.handles().get(other)).isNull();
  }

  @Test
  void aDerivedIdIsOnlyRegisteredWithItsOwnKey() throws Exception {
    MailboxOwner owner = MailboxOwner.create();
    MailboxOwner other = MailboxOwner.create();
    long expires = System.currentTimeMillis() + 60_000;
    register(owner, owner.ohId(), expires, owner.ownerSignature(nodeId, expires));

    assertThat(register(other, owner.ohId(), expires, other.ownerSignature(nodeId, expires)))
        .isEqualTo(Status.OH_ID_MISMATCH);
    assertThat(store.handles().get(owner.ohId()).getOhAuthPublicKey()).isEqualTo(owner.publicKey());
  }

  @Test
  void registerChecksTheIdBeforeTheStore() throws Exception {
    MailboxOwner owner = MailboxOwner.create();
    MailboxOwner other = MailboxOwner.create();
    OhId stored = randomOhId();
    putStored(stored, owner);
    long expires = System.currentTimeMillis() + 60_000;

    assertThat(register(other, stored, expires, other.ownerSignature(nodeId, expires)))
        .isEqualTo(Status.OH_ID_MISMATCH);
    assertThat(store.handles().get(stored).getOhAuthPublicKey()).isEqualTo(owner.publicKey());
  }

  @Test
  void registerRequiresAnOwnerSignatureForThisNode() throws Exception {
    MailboxOwner owner = MailboxOwner.create();
    long expires = System.currentTimeMillis() + 60_000;

    assertThat(register(owner, owner.ohId(), expires, new byte[0]))
        .isEqualTo(Status.INVALID_SIGNATURE);
    assertThat(register(owner, owner.ohId(), expires, new byte[64]))
        .isEqualTo(Status.INVALID_SIGNATURE);
    assertThat(
            register(owner, owner.ohId(), expires, owner.ownerSignature(new KademliaId(), expires)))
        .isEqualTo(Status.INVALID_SIGNATURE);
    assertThat(register(owner, owner.ohId(), expires, owner.ownerSignature(nodeId, expires + 1)))
        .isEqualTo(Status.INVALID_SIGNATURE);
    assertThat(store.handles().get(owner.ohId())).isNull();
  }

  @Test
  void aDerivedIdWithoutStoredOwnerSignatureIsNotFound() throws Exception {
    MailboxOwner owner = MailboxOwner.create();
    putStored(owner.ohId(), owner);

    assertThat(fetch(owner, owner.ohId())).isEqualTo(Status.NOT_FOUND);
    assertThat(subscribe(owner, owner.ohId())).isEqualTo(Status.NOT_FOUND);
  }

  @Test
  void depositFetchAndSubscribeCheckAgainstTheStoredKey() throws Exception {
    MailboxOwner owner = MailboxOwner.create();
    OhId stored = randomOhId();
    putStored(stored, owner);

    assertThat(service.depositMessage(stored, new byte[] {1}))
        .isEqualTo(OutboundService.DepositResult.DEPOSITED);
    assertThat(fetch(owner, stored)).isEqualTo(Status.OK);
    assertThat(subscribe(owner, stored)).isEqualTo(Status.OK);
  }

  @Test
  void anOwnerSignatureForAnotherNodeIdCountsAsNone() throws Exception {
    MailboxOwner owner = MailboxOwner.create();
    long expires = System.currentTimeMillis() + 60_000;
    register(owner, owner.ohId(), expires, owner.ownerSignature(nodeId, expires));

    KademliaId changed = new KademliaId();
    OutboundService restarted = new OutboundService(store, changed);

    assertThat(fetch(restarted, peer(), owner, owner.ohId())).isEqualTo(Status.NOT_FOUND);
    assertThat(subscribe(restarted, peer(), owner, owner.ohId())).isEqualTo(Status.NOT_FOUND);
    assertThat(store.handles().listActiveOhIds(System.currentTimeMillis(), false, changed))
        .isEmpty();
    assertThat(store.handles().listActiveOhIds(System.currentTimeMillis(), false, nodeId))
        .containsExactly(owner.ohId());
  }

  @Test
  void theSignedExpiryIsTheRequestedOneAlsoWhenTheLeaseIsClamped() throws Exception {
    MailboxOwner owner = MailboxOwner.create();
    long expires = System.currentTimeMillis() + 30L * 86_400_000L;

    assertThat(register(owner, owner.ohId(), expires, owner.ownerSignature(nodeId, expires)))
        .isEqualTo(Status.OK);

    OutboundHandleStore.HandleRecord stored = store.handles().get(owner.ohId());
    assertThat(stored.getExpiresAtMs()).isLessThan(expires);
    long now = System.currentTimeMillis();
    KadContent announced = OhDht.buildAnnounceContent(owner.ohId(), nodeId, stored, now);
    assertThat(OhDht.extractValidRecord(List.of(announced), owner.ohId(), now)).isNotNull();
  }

  @Test
  void requestsWithAWrongIdFillTheConnectionWindow() throws Exception {
    MailboxOwner owner = MailboxOwner.create();
    long expires = System.currentTimeMillis() + 60_000;
    Peer peer = peer();

    for (int i = 0; i < MailboxLimits.REGISTER_LIMIT_PER_WINDOW; i++) {
      assertThat(register(peer, owner, randomOhId(), expires, new byte[0], owner, 0))
          .isEqualTo(Status.OH_ID_MISMATCH);
    }
    assertThat(register(peer, owner, randomOhId(), expires, new byte[0], owner, 0))
        .isEqualTo(Status.RATE_LIMIT);
  }

  @Test
  void registerChecksTheIdThenTheCommandSignatureThenTheOwnerSignature() throws Exception {
    MailboxOwner owner = MailboxOwner.create();
    MailboxOwner stranger = MailboxOwner.create();
    long expires = System.currentTimeMillis() + 60_000;

    assertThat(register(peer(), owner, randomOhId(), expires, new byte[0], stranger, 0))
        .isEqualTo(Status.OH_ID_MISMATCH);
    // no owner signature and a timestamp outside the window: the command is judged first
    assertThat(register(peer(), owner, owner.ohId(), expires, new byte[0], owner, -3_600_000))
        .isEqualTo(Status.INVALID_TIMESTAMP);
  }

  @Test
  void aRegisterWithAnotherKeyEndsTheSubscription() throws Exception {
    MailboxOwner owner = MailboxOwner.create();
    MailboxOwner stranger = MailboxOwner.create();
    putStored(owner.ohId(), stranger);
    Peer subscriber = peer();
    assertThat(subscribe(service, subscriber, stranger, owner.ohId())).isEqualTo(Status.OK);
    PeerTestSupport.writeBuffer(subscriber).clear();
    long expires = System.currentTimeMillis() + 60_000;

    assertThat(register(owner, owner.ohId(), expires, owner.ownerSignature(nodeId, expires)))
        .isEqualTo(Status.OK);
    service.depositMessage(owner.ohId(), new byte[] {1});

    assertThat(PeerTestSupport.writeBuffer(subscriber).position()).isZero();
  }

  @Test
  void aRenewalKeepsTheSubscription() throws Exception {
    MailboxOwner owner = MailboxOwner.create();
    long expires = System.currentTimeMillis() + 60_000;
    register(owner, owner.ohId(), expires, owner.ownerSignature(nodeId, expires));
    Peer subscriber = peer();
    assertThat(subscribe(service, subscriber, owner, owner.ohId())).isEqualTo(Status.OK);
    PeerTestSupport.writeBuffer(subscriber).clear();

    register(owner, owner.ohId(), expires, owner.ownerSignature(nodeId, expires));
    service.depositMessage(owner.ohId(), new byte[] {1});

    assertThat(PeerTestSupport.writeBuffer(subscriber).position()).isPositive();
  }

  @Test
  void aSubscriptionIsNotServedAfterRevokeAndRegisterWithAnotherKey() throws Exception {
    MailboxOwner owner = MailboxOwner.create();
    MailboxOwner stranger = MailboxOwner.create();
    putStored(owner.ohId(), stranger);
    Peer subscriber = peer();
    assertThat(subscribe(service, subscriber, stranger, owner.ohId())).isEqualTo(Status.OK);
    PeerTestSupport.writeBuffer(subscriber).clear();
    assertThat(revoke(stranger, owner.ohId())).isEqualTo(Status.OK);

    assertNoNotifyAfterRegister(owner, subscriber);
  }

  @Test
  void aSubscriptionIsNotServedAfterExpiryAndRegisterWithAnotherKey() throws Exception {
    MailboxOwner owner = MailboxOwner.create();
    MailboxOwner stranger = MailboxOwner.create();
    putStored(owner.ohId(), stranger);
    Peer subscriber = peer();
    assertThat(subscribe(service, subscriber, stranger, owner.ohId())).isEqualTo(Status.OK);
    PeerTestSupport.writeBuffer(subscriber).clear();
    assertThat(store.cleanupExpiredHandles(System.currentTimeMillis() + 120_000)).isEqualTo(1);

    assertNoNotifyAfterRegister(owner, subscriber);
  }

  private void assertNoNotifyAfterRegister(MailboxOwner owner, Peer subscriber) throws Exception {
    long expires = System.currentTimeMillis() + 60_000;
    assertThat(register(owner, owner.ohId(), expires, owner.ownerSignature(nodeId, expires)))
        .isEqualTo(Status.OK);

    assertThat(service.depositMessage(owner.ohId(), new byte[] {1}))
        .isEqualTo(OutboundService.DepositResult.DEPOSITED);

    assertThat(PeerTestSupport.writeBuffer(subscriber).position()).isZero();
  }

  private Status revoke(MailboxOwner key, OhId ohId) throws Exception {
    long now = System.currentTimeMillis();
    byte[] nonce = nonce();
    ByteBuffer body = body(Command.OUTBOUND_REVOKE_OH_REQ, ohId, 8 + nonce.length);
    body.putLong(now).put(nonce);
    Peer peer = peer();
    service.handleRevoke(
        peer,
        RevokeOhRequest.newBuilder()
            .setOhId(ohId.toByteString())
            .setTimestampMs(now)
            .setNonce(ByteString.copyFrom(nonce))
            .setSignature(ByteString.copyFrom(key.sign(body.array())))
            .build());
    return RevokeOhResponse.parseFrom(response(peer)).getStatus();
  }

  private void putStored(OhId ohId, MailboxOwner owner) {
    long now = System.currentTimeMillis();
    store
        .handles()
        .put(ohId, new OutboundHandleStore.HandleRecord(owner.publicKey(), now, now + 60_000));
  }

  private static OhId randomOhId() {
    byte[] id = new byte[OhId.GARLIC_BYTES];
    RANDOM.nextBytes(id);
    return OhId.fromBytes(id);
  }

  private Status register(MailboxOwner key, OhId ohId, long expires, byte[] ownerSignature)
      throws Exception {
    return register(peer(), key, ohId, expires, ownerSignature, key, 0);
  }

  private Status register(
      Peer peer,
      MailboxOwner key,
      OhId ohId,
      long expires,
      byte[] ownerSignature,
      MailboxOwner commandSigner,
      long timestampOffset)
      throws Exception {
    long now = System.currentTimeMillis() + timestampOffset;
    byte[] nonce = nonce();
    ByteBuffer body = body(Command.OUTBOUND_REGISTER_OH_REQ, ohId, 8 + 8 + nonce.length);
    body.putLong(expires).putLong(now).put(nonce);
    PeerTestSupport.writeBuffer(peer).clear();
    service.handleRegister(
        peer,
        RegisterOhRequest.newBuilder()
            .setOhId(ohId.toByteString())
            .setOhAuthPublicKey(ByteString.copyFrom(key.publicKey()))
            .setRequestedExpiresAt(expires)
            .setTimestampMs(now)
            .setNonce(ByteString.copyFrom(nonce))
            .setSignature(ByteString.copyFrom(commandSigner.sign(body.array())))
            .setOwnerSignature(ByteString.copyFrom(ownerSignature))
            .build());
    return RegisterOhResponse.parseFrom(response(peer)).getStatus();
  }

  private Status fetch(MailboxOwner key, OhId ohId) throws Exception {
    return fetch(service, peer(), key, ohId);
  }

  private static Status fetch(OutboundService service, Peer peer, MailboxOwner key, OhId ohId)
      throws Exception {
    long now = System.currentTimeMillis();
    byte[] nonce = nonce();
    ByteBuffer body = body(Command.OUTBOUND_FETCH_REQ, ohId, 8 + nonce.length + 4 + 8);
    body.putLong(now).put(nonce).putInt(10).putLong(0);
    service.handleFetch(
        peer,
        FetchRequest.newBuilder()
            .setOhId(ohId.toByteString())
            .setLimit(10)
            .setTimestampMs(now)
            .setNonce(ByteString.copyFrom(nonce))
            .setSignature(ByteString.copyFrom(key.sign(body.array())))
            .build());
    return FetchResponse.parseFrom(response(peer)).getStatus();
  }

  private Status subscribe(MailboxOwner key, OhId ohId) throws Exception {
    return subscribe(service, peer(), key, ohId);
  }

  private static Status subscribe(OutboundService service, Peer peer, MailboxOwner key, OhId ohId)
      throws Exception {
    long now = System.currentTimeMillis();
    byte[] nonce = nonce();
    ByteBuffer body = body(Command.OUTBOUND_SUBSCRIBE_REQ, ohId, 8 + nonce.length);
    body.putLong(now).put(nonce);
    service.handleSubscribe(
        peer,
        SubscribeRequest.newBuilder()
            .setOhId(ohId.toByteString())
            .setTimestampMs(now)
            .setNonce(ByteString.copyFrom(nonce))
            .setSignature(ByteString.copyFrom(key.sign(body.array())))
            .build());
    return SubscribeResponse.parseFrom(response(peer)).getStatus();
  }

  private static ByteBuffer body(byte command, OhId ohId, int rest) {
    ByteBuffer buffer = ByteBuffer.allocate(2 + ohId.length() + rest);
    buffer.put(OutboundAuth.SIGNING_VERSION_ED25519).put(command);
    ohId.writeTo(buffer);
    return buffer;
  }

  private static byte[] nonce() {
    byte[] nonce = new byte[16];
    RANDOM.nextBytes(nonce);
    return nonce;
  }

  private Peer peer() {
    Peer peer = new Peer("127.0.0.1", port.incrementAndGet());
    PeerTestSupport.initWriteBuffer(peer, 8192);
    PeerTestSupport.writeBuffer(peer).clear();
    peer.setConnected(true);
    return peer;
  }

  private static byte[] response(Peer peer) {
    ByteBuffer buffer = PeerTestSupport.writeBuffer(peer);
    buffer.flip();
    buffer.get();
    byte[] payload = new byte[buffer.getInt()];
    buffer.get(payload);
    return payload;
  }
}
