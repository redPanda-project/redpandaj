package im.redpanda.mailbox;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import im.redpanda.identity.KademliaId;
import im.redpanda.identity.NodeId;
import im.redpanda.outbound.v1.RegisterOhRequest;
import im.redpanda.testutil.MailboxOwner;
import im.redpanda.transport.Peer;
import im.redpanda.transport.PeerTestSupport;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class OutboundIntegrationTest {

  private static final KademliaId NODE_ID = new KademliaId();

  private OutboundService service;
  private OutboundHandleStore handleStore;
  private OutboundMailboxStore mailboxStore;
  private Peer peer;

  private NodeId clientNode;

  @BeforeEach
  void setUp() {
    OutboundStore store = OutboundStore.inMemory();
    handleStore = store.handles();
    mailboxStore = store.mailbox();
    service = new OutboundService(store, NODE_ID);
    peer = new Peer("127.0.0.1", 12345);
    PeerTestSupport.initWriteBuffer(peer, 4096);
    PeerTestSupport.writeBuffer(peer).flip();
    PeerTestSupport.writeBuffer(peer).clear();
    peer.setConnected(true);

    // Generate valid client identity
    clientNode = NodeId.generateWithSimpleKey();
  }

  @Test
  void registerValidRequestSuccess() throws Exception {
    RegisterOhRequest req = createSignedRegisterRequest();
    service.handleRegister(peer, req);

    // Verify response
    PeerTestSupport.writeBuffer(peer).flip();
    byte cmd = PeerTestSupport.writeBuffer(peer).get();
    assertEquals(im.redpanda.core.Command.OUTBOUND_REGISTER_OH_RES, cmd);
    int len = PeerTestSupport.writeBuffer(peer).getInt();
    byte[] payload = new byte[len];
    PeerTestSupport.writeBuffer(peer).get(payload);

    im.redpanda.outbound.v1.RegisterOhResponse res =
        im.redpanda.outbound.v1.RegisterOhResponse.parseFrom(payload);

    assertEquals(im.redpanda.outbound.v1.Status.OK, res.getStatus());
  }

  @Test
  void fetchSuccess() throws Exception {
    // 1. Register first
    RegisterOhRequest regReq = createSignedRegisterRequest();
    service.handleRegister(peer, regReq);
    PeerTestSupport.writeBuffer(peer).clear(); // Clear register response

    // 2. Add some mail manually to store for testing fetch
    OhId ohId = OhId.fromBytes(OhId.derivedFrom(clientNode.getVerifyKeyBytes()).toBytes());
    mailboxStore.addMessage(
        ohId,
        im.redpanda.outbound.v1.MailItem.newBuilder()
            .setPayload(com.google.protobuf.ByteString.copyFromUtf8("TestMsg"))
            .build());

    // 3. Fetch
    im.redpanda.outbound.v1.FetchRequest fetchReq = createSignedFetchRequest();
    service.handleFetch(peer, fetchReq);

    // 4. Verify
    PeerTestSupport.writeBuffer(peer).flip();
    byte cmd = PeerTestSupport.writeBuffer(peer).get();
    assertEquals(im.redpanda.core.Command.OUTBOUND_FETCH_RES, cmd);
    int len = PeerTestSupport.writeBuffer(peer).getInt();
    byte[] payload = new byte[len];
    PeerTestSupport.writeBuffer(peer).get(payload);

    im.redpanda.outbound.v1.FetchResponse res =
        im.redpanda.outbound.v1.FetchResponse.parseFrom(payload);

    assertEquals(im.redpanda.outbound.v1.Status.OK, res.getStatus());
    assertEquals(1, res.getItemsCount());
    assertEquals("TestMsg", res.getItems(0).getPayload().toStringUtf8());
  }

  @Test
  void revokeSuccess() throws Exception {
    // 1. Register first
    RegisterOhRequest regReq = createSignedRegisterRequest();
    service.handleRegister(peer, regReq);
    PeerTestSupport.writeBuffer(peer).clear();

    // 2. Revoke
    im.redpanda.outbound.v1.RevokeOhRequest revokeReq = createSignedRevokeRequest();
    service.handleRevoke(peer, revokeReq);

    // 3. Verify Response
    PeerTestSupport.writeBuffer(peer).flip();
    byte cmd = PeerTestSupport.writeBuffer(peer).get();
    assertEquals(im.redpanda.core.Command.OUTBOUND_REVOKE_OH_RES, cmd);
    int len = PeerTestSupport.writeBuffer(peer).getInt();
    byte[] payload = new byte[len];
    PeerTestSupport.writeBuffer(peer).get(payload);

    im.redpanda.outbound.v1.RevokeOhResponse res =
        im.redpanda.outbound.v1.RevokeOhResponse.parseFrom(payload);

    assertEquals(im.redpanda.outbound.v1.Status.OK, res.getStatus());

    // 4. Verify store is empty
    assertNull(
        handleStore.get(
            OhId.fromBytes(OhId.derivedFrom(clientNode.getVerifyKeyBytes()).toBytes())));
  }

  @Test
  void fetchNotFound() throws Exception {
    im.redpanda.outbound.v1.FetchRequest fetchReq = createSignedFetchRequest();
    service.handleFetch(peer, fetchReq);

    PeerTestSupport.writeBuffer(peer).flip();
    byte cmd = PeerTestSupport.writeBuffer(peer).get();
    assertEquals(im.redpanda.core.Command.OUTBOUND_FETCH_RES, cmd);
    int len = PeerTestSupport.writeBuffer(peer).getInt();
    byte[] payload = new byte[len];
    PeerTestSupport.writeBuffer(peer).get(payload);

    im.redpanda.outbound.v1.FetchResponse res =
        im.redpanda.outbound.v1.FetchResponse.parseFrom(payload);

    assertEquals(im.redpanda.outbound.v1.Status.NOT_FOUND, res.getStatus());
  }

  @Test
  void revokeNotFound() throws Exception {
    im.redpanda.outbound.v1.RevokeOhRequest revokeReq = createSignedRevokeRequest();
    service.handleRevoke(peer, revokeReq);

    PeerTestSupport.writeBuffer(peer).flip();
    byte cmd = PeerTestSupport.writeBuffer(peer).get();
    assertEquals(im.redpanda.core.Command.OUTBOUND_REVOKE_OH_RES, cmd);
    int len = PeerTestSupport.writeBuffer(peer).getInt();
    byte[] payload = new byte[len];
    PeerTestSupport.writeBuffer(peer).get(payload);

    im.redpanda.outbound.v1.RevokeOhResponse res =
        im.redpanda.outbound.v1.RevokeOhResponse.parseFrom(payload);

    assertEquals(im.redpanda.outbound.v1.Status.NOT_FOUND, res.getStatus());
  }

  /**
   * T129 (TD148): a correctly signed register with an oh_id that is not exactly 20 bytes is
   * rejected before rate-limit and signature check, and no handle is stored. 16 and 64 were the
   * bounds of the pre-T129 range; no garlic deposit can reach such a mailbox.
   */
  @ParameterizedTest
  @ValueSource(ints = {16, 19, 21, 32, 64})
  void registerWithNon20ByteOhIdIsBadRequest(int length) throws Exception {
    long now = System.currentTimeMillis();
    long expires = now + 60000;
    byte[] ohId = new byte[length];
    new java.util.Random().nextBytes(ohId);
    byte[] nonce = getRandomNonce();
    RegisterOhRequest req =
        RegisterOhRequest.newBuilder()
            .setOhId(com.google.protobuf.ByteString.copyFrom(ohId))
            .setOhAuthPublicKey(
                com.google.protobuf.ByteString.copyFrom(clientNode.getVerifyKeyBytes()))
            .setRequestedExpiresAt(expires)
            .setOwnerSignature(
                com.google.protobuf.ByteString.copyFrom(
                    MailboxOwner.of(clientNode).ownerSignature(NODE_ID, expires)))
            .setTimestampMs(now)
            .setNonce(com.google.protobuf.ByteString.copyFrom(nonce))
            .setSignature(
                com.google.protobuf.ByteString.copyFrom(signRegister(ohId, expires, now, nonce)))
            .build();

    service.handleRegister(peer, req);

    PeerTestSupport.writeBuffer(peer).flip();
    assertEquals(
        im.redpanda.core.Command.OUTBOUND_REGISTER_OH_RES, PeerTestSupport.writeBuffer(peer).get());
    byte[] payload = new byte[PeerTestSupport.writeBuffer(peer).getInt()];
    PeerTestSupport.writeBuffer(peer).get(payload);
    assertEquals(
        im.redpanda.outbound.v1.Status.BAD_REQUEST,
        im.redpanda.outbound.v1.RegisterOhResponse.parseFrom(payload).getStatus());
    assertEquals(0, handleStore.listActiveOhIds(now, false, NODE_ID).size());
  }

  // --- Helpers ---

  private RegisterOhRequest createSignedRegisterRequest() {
    long now = System.currentTimeMillis();
    long expires = now + 60000;
    byte[] ohId = OhId.derivedFrom(clientNode.getVerifyKeyBytes()).toBytes();
    byte[] nonce = getRandomNonce();

    byte[] signature = signRegister(ohId, expires, now, nonce);

    return RegisterOhRequest.newBuilder()
        .setOhId(com.google.protobuf.ByteString.copyFrom(ohId))
        .setOhAuthPublicKey(com.google.protobuf.ByteString.copyFrom(clientNode.getVerifyKeyBytes()))
        .setRequestedExpiresAt(expires)
        .setOwnerSignature(
            com.google.protobuf.ByteString.copyFrom(
                MailboxOwner.of(clientNode).ownerSignature(NODE_ID, expires)))
        .setTimestampMs(now)
        .setNonce(com.google.protobuf.ByteString.copyFrom(nonce))
        .setSignature(com.google.protobuf.ByteString.copyFrom(signature))
        .build();
  }

  private im.redpanda.outbound.v1.FetchRequest createSignedFetchRequest() {
    long now = System.currentTimeMillis();
    byte[] ohId = OhId.derivedFrom(clientNode.getVerifyKeyBytes()).toBytes();
    byte[] nonce = getRandomNonce();
    int limit = 10;
    long cursor = 0;

    byte[] signature = signFetch(ohId, limit, cursor, now, nonce);

    return im.redpanda.outbound.v1.FetchRequest.newBuilder()
        .setOhId(com.google.protobuf.ByteString.copyFrom(ohId))
        .setCursor(cursor)
        .setLimit(limit)
        .setTimestampMs(now)
        .setNonce(com.google.protobuf.ByteString.copyFrom(nonce))
        .setSignature(com.google.protobuf.ByteString.copyFrom(signature))
        .build();
  }

  private im.redpanda.outbound.v1.RevokeOhRequest createSignedRevokeRequest() {
    long now = System.currentTimeMillis();
    byte[] ohId = OhId.derivedFrom(clientNode.getVerifyKeyBytes()).toBytes();
    byte[] nonce = getRandomNonce();

    byte[] signature = signRevoke(ohId, now, nonce);

    return im.redpanda.outbound.v1.RevokeOhRequest.newBuilder()
        .setOhId(com.google.protobuf.ByteString.copyFrom(ohId))
        .setTimestampMs(now)
        .setNonce(com.google.protobuf.ByteString.copyFrom(nonce))
        .setSignature(com.google.protobuf.ByteString.copyFrom(signature))
        .build();
  }

  private byte[] getRandomNonce() {
    byte[] n = new byte[8];
    new java.util.Random().nextBytes(n);
    return n;
  }

  // Use Guava or manual concat
  private byte[] signRegister(byte[] ohId, long expires, long ts, byte[] nonce) {
    java.io.ByteArrayOutputStream bos = new java.io.ByteArrayOutputStream();
    try {
      bos.write(OutboundAuth.SIGNING_VERSION_ED25519);
      bos.write(im.redpanda.core.Command.OUTBOUND_REGISTER_OH_REQ);
      bos.write(ohId);
      bos.write(com.google.common.primitives.Longs.toByteArray(expires));
      bos.write(com.google.common.primitives.Longs.toByteArray(ts));
      bos.write(nonce);
    } catch (Exception e) {
      // Ignored for testing; signature generation failures will fail test elsewhere
    }
    return clientNode.sign(bos.toByteArray());
  }

  private byte[] signFetch(byte[] ohId, int limit, long cursor, long ts, byte[] nonce) {
    java.io.ByteArrayOutputStream bos = new java.io.ByteArrayOutputStream();
    try {
      bos.write(OutboundAuth.SIGNING_VERSION_ED25519);
      bos.write(im.redpanda.core.Command.OUTBOUND_FETCH_REQ);
      bos.write(ohId);
      bos.write(com.google.common.primitives.Longs.toByteArray(ts));
      bos.write(nonce);
      bos.write(com.google.common.primitives.Ints.toByteArray(limit));
      bos.write(com.google.common.primitives.Longs.toByteArray(cursor));

    } catch (Exception e) {
      // Ignored for testing helper
    }
    // I will rewrite the whole method body to be safe and match OutboundService.
    return clientNode.sign(bos.toByteArray());
  }

  private byte[] signRevoke(byte[] ohId, long ts, byte[] nonce) {
    java.io.ByteArrayOutputStream bos = new java.io.ByteArrayOutputStream();
    try {
      bos.write(OutboundAuth.SIGNING_VERSION_ED25519);
      bos.write(im.redpanda.core.Command.OUTBOUND_REVOKE_OH_REQ);
      bos.write(ohId);
      bos.write(com.google.common.primitives.Longs.toByteArray(ts));
      bos.write(nonce);
    } catch (Exception e) {
      // Ignored for testing helper
    }
    return clientNode.sign(bos.toByteArray());
  }

  @Test
  void registerInvalidSignatureFails() throws Exception {
    RegisterOhRequest req = createSignedRegisterRequest();
    // Tamper with signature
    byte[] badSig = req.getSignature().toByteArray();
    badSig[0] ^= 1;
    RegisterOhRequest tampered =
        req.toBuilder().setSignature(com.google.protobuf.ByteString.copyFrom(badSig)).build();

    service.handleRegister(peer, tampered);

    PeerTestSupport.writeBuffer(peer).flip();
    byte cmd = PeerTestSupport.writeBuffer(peer).get();
    assertEquals(im.redpanda.core.Command.OUTBOUND_REGISTER_OH_RES, cmd);
    int len = PeerTestSupport.writeBuffer(peer).getInt();
    byte[] payload = new byte[len];
    PeerTestSupport.writeBuffer(peer).get(payload);

    im.redpanda.outbound.v1.RegisterOhResponse res =
        im.redpanda.outbound.v1.RegisterOhResponse.parseFrom(payload);

    assertEquals(im.redpanda.outbound.v1.Status.INVALID_SIGNATURE, res.getStatus());
  }

  @Test
  void fetchInvalidSignatureFails() throws Exception {
    // 1. Register first
    RegisterOhRequest regReq = createSignedRegisterRequest();
    service.handleRegister(peer, regReq);
    PeerTestSupport.writeBuffer(peer).clear();

    // 2. Fetch with bad signature
    im.redpanda.outbound.v1.FetchRequest fetchReq = createSignedFetchRequest();
    byte[] badSig = fetchReq.getSignature().toByteArray();
    badSig[0] ^= 1;
    im.redpanda.outbound.v1.FetchRequest tampered =
        fetchReq.toBuilder().setSignature(com.google.protobuf.ByteString.copyFrom(badSig)).build();

    service.handleFetch(peer, tampered);

    PeerTestSupport.writeBuffer(peer).flip();
    byte cmd = PeerTestSupport.writeBuffer(peer).get();
    assertEquals(im.redpanda.core.Command.OUTBOUND_FETCH_RES, cmd);
    int len = PeerTestSupport.writeBuffer(peer).getInt();
    byte[] payload = new byte[len];
    PeerTestSupport.writeBuffer(peer).get(payload);

    im.redpanda.outbound.v1.FetchResponse res =
        im.redpanda.outbound.v1.FetchResponse.parseFrom(payload);

    assertEquals(im.redpanda.outbound.v1.Status.INVALID_SIGNATURE, res.getStatus());
  }
}
