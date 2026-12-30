package im.redpanda.golden;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.ByteString;
import im.redpanda.core.Command;
import im.redpanda.identity.KademliaId;
import im.redpanda.mailbox.OhId;
import im.redpanda.mailbox.OutboundAuth;
import im.redpanda.mailbox.OutboundService;
import im.redpanda.mailbox.OutboundStore;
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
import im.redpanda.transport.Peer;
import java.nio.ByteBuffer;
import java.util.Arrays;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * Golden bytes of the mailbox (outbound handle) authentication: the signing-byte layout of the five
 * signed requests and the Ed25519 check the node runs on them.
 *
 * <p>Signature: {@code Ed25519(0x02 || signing bytes)} with the 32-byte OH auth key, where the
 * signing bytes are
 *
 * <pre>
 * register : [1 cmd 150][20 oh_id][8 requested_expires_at][8 timestamp_ms][nonce]
 * fetch    : [1 cmd 152][20 oh_id][8 timestamp_ms][nonce][4 limit][8 cursor]
 * revoke   : [1 cmd 154][20 oh_id][8 timestamp_ms][nonce]
 * ack_fetch: [1 cmd 156][20 oh_id][8 acked_sequence_id][8 timestamp_ms][nonce]
 * subscribe: [1 cmd 159][20 oh_id][8 timestamp_ms][nonce]
 * </pre>
 *
 * <p>A register also carries the owner signature over {@code [0x02 | "redpanda.oh.owner.v1" | oh_id
 * | node_id | requested_expires_at]}, and the handlers only register the id derived from the key.
 *
 * <p>Two levels, because the node only accepts timestamps within five minutes of its clock:
 *
 * <ul>
 *   <li><b>checked-in signatures</b> over the layouts with a fixed timestamp go through {@code
 *       OutboundAuth.verify}, whose freshness check takes the timestamp as a separate argument;
 *   <li><b>the request handlers</b> of {@code OutboundService} get requests stamped with the
 *       current time and signed by the independent {@link Reference} signer over the layout this
 *       test assembles itself — accepted only if the node assembles the very same bytes.
 * </ul>
 *
 * <p>Production API used: {@code new OutboundAuth()}, {@code OutboundAuth.verify(byte[], byte[],
 * byte[], long, OhId, byte[])}, {@code OutboundAuth.AuthResult}, {@code new
 * OutboundService(OutboundStore, KademliaId)}, {@code handleRegister / handleFetch / handleRevoke /
 * handleSubscribe / handleAckFetch (Peer, request)}, {@code depositMessage(OhId, byte[])}, {@code
 * OutboundStore.inMemory()}, {@code OhId.fromBytes}, the request/response protobuf messages.
 */
class MailboxAuthGoldenTest {

  @RegisterExtension static final GoldenFile GOLDEN = GoldenFile.open("mailbox-auth");

  private static final String OWNER = "mailbox-owner";
  private static final byte[] OH_ID = Fixtures.counting(0xE0, 20);

  /** The handlers only register the id derived from the key. */
  private static final byte[] REGISTERED_OH_ID =
      Arrays.copyOf(
          Reference.sha256(Fixtures.ascii("redpanda.oh.v1"), Fixtures.verifyKey(OWNER)), 20);

  private static final byte[] NODE_ID = Fixtures.kademliaId("carol");

  /** 2026-07-15T12:34:56.789Z, for the checked-in signatures. */
  private static final long FIXED_TIMESTAMP = 1784118896789L;

  private static final byte CMD_REGISTER = (byte) 150;
  private static final byte CMD_FETCH = (byte) 152;
  private static final byte CMD_REVOKE = (byte) 154;
  private static final byte CMD_ACK_FETCH = (byte) 156;
  private static final byte CMD_SUBSCRIBE = (byte) 159;

  private OutboundService service;
  private int nextPort = 9800;
  private int nextNonce = 1;

  @BeforeEach
  void setUp() {
    service = new OutboundService(OutboundStore.inMemory(), new KademliaId(NODE_ID));
  }

  // ---------------------------------------------------------------------------------------------
  // the documented layouts, assembled independently of production code
  // ---------------------------------------------------------------------------------------------

  private static byte[] registerBytes(byte[] ohId, long expires, long timestamp, byte[] nonce) {
    return ByteBuffer.allocate(1 + 20 + 8 + 8 + nonce.length)
        .put(CMD_REGISTER)
        .put(ohId)
        .putLong(expires)
        .putLong(timestamp)
        .put(nonce)
        .array();
  }

  private static byte[] fetchBytes(
      byte[] ohId, long timestamp, byte[] nonce, int limit, long cursor) {
    return ByteBuffer.allocate(1 + 20 + 8 + nonce.length + 4 + 8)
        .put(CMD_FETCH)
        .put(ohId)
        .putLong(timestamp)
        .put(nonce)
        .putInt(limit)
        .putLong(cursor)
        .array();
  }

  private static byte[] plainBytes(byte command, byte[] ohId, long timestamp, byte[] nonce) {
    return ByteBuffer.allocate(1 + 20 + 8 + nonce.length)
        .put(command)
        .put(ohId)
        .putLong(timestamp)
        .put(nonce)
        .array();
  }

  private static byte[] ackFetchBytes(byte[] ohId, long acked, long timestamp, byte[] nonce) {
    return ByteBuffer.allocate(1 + 20 + 8 + 8 + nonce.length)
        .put(CMD_ACK_FETCH)
        .put(ohId)
        .putLong(acked)
        .putLong(timestamp)
        .put(nonce)
        .array();
  }

  /** What the owner signs for the hosting node, without the version byte. */
  private static byte[] ownerBytes(long expires) {
    return Reference.concat(
        Fixtures.ascii("redpanda.oh.owner.v1"),
        REGISTERED_OH_ID,
        NODE_ID,
        ByteBuffer.allocate(8).putLong(expires).array());
  }

  /** {@code Ed25519(0x02 || signingBytes)} with the owner's key. */
  private static byte[] sign(byte[] signingBytes) {
    return Reference.ed25519Sign(
        Fixtures.seed(OWNER), Reference.concat(new byte[] {0x02}, signingBytes));
  }

  private byte[] freshNonce() {
    return Fixtures.counting(nextNonce++ * 16, 16);
  }

  private Peer freshClient() {
    return Fixtures.client(nextPort++);
  }

  // ---------------------------------------------------------------------------------------------
  // checked-in signatures through OutboundAuth
  // ---------------------------------------------------------------------------------------------

  @Test
  void checkedInSignaturesOfAllFiveRequestTypesAreAccepted() {
    byte[] nonce = Fixtures.counting(0x70, 16);
    String[] names = {"register", "fetch", "revoke", "ack-fetch", "subscribe"};
    byte[][] layouts = {
      registerBytes(OH_ID, FIXED_TIMESTAMP + 86_400_000L, FIXED_TIMESTAMP, nonce),
      fetchBytes(OH_ID, FIXED_TIMESTAMP, nonce, 50, 7),
      plainBytes(CMD_REVOKE, OH_ID, FIXED_TIMESTAMP, nonce),
      ackFetchBytes(OH_ID, 42, FIXED_TIMESTAMP, nonce),
      plainBytes(CMD_SUBSCRIBE, OH_ID, FIXED_TIMESTAMP, nonce)
    };
    long now = System.currentTimeMillis(); // only for the node's freshness window, not signed
    OhId ohId = OhId.fromBytes(OH_ID);
    byte[] authKey = Fixtures.verifyKey(OWNER);
    GOLDEN.bytes("owner.auth-public-key", authKey);

    for (int i = 0; i < names.length; i++) {
      byte[] layout = layouts[i];
      // NB: "*.signing-bytes" pins the bytes this test assembles itself (the documented layout),
      // not bytes the node produced; the node is held to them by the signature checks below and
      // by the handler tests, which only accept a signature over exactly this layout
      GOLDEN.bytes(names[i] + ".signing-bytes", layout);
      byte[] signature = GOLDEN.input(names[i] + ".signature", () -> sign(layout));
      assertThat(signature).as(names[i]).isEqualTo(sign(layout));

      // each check with a nonce of its own in the replay cache (the cache key is not signed)
      byte[] replayNonce = Fixtures.counting(i * 10, 16);
      assertThat(new OutboundAuth().verify(authKey, layout, signature, now, ohId, replayNonce))
          .as(names[i])
          .isEqualTo(OutboundAuth.AuthResult.OK);

      // one bit of the signed bytes, of the signature, another key, a missing version byte
      byte[] otherLayout = layout.clone();
      otherLayout[otherLayout.length - 1] ^= 0x01;
      byte[] otherSignature = signature.clone();
      otherSignature[5] ^= 0x01;
      byte[] unversioned = Reference.ed25519Sign(Fixtures.seed(OWNER), layout);
      byte[] version1 =
          Reference.ed25519Sign(Fixtures.seed(OWNER), Reference.concat(new byte[] {0x01}, layout));
      OutboundAuth auth = new OutboundAuth();
      assertThat(auth.verify(authKey, otherLayout, signature, now, ohId, replayNonce))
          .isEqualTo(OutboundAuth.AuthResult.INVALID_SIGNATURE);
      assertThat(auth.verify(authKey, layout, otherSignature, now, ohId, replayNonce))
          .isEqualTo(OutboundAuth.AuthResult.INVALID_SIGNATURE);
      assertThat(
              auth.verify(Fixtures.verifyKey("alice"), layout, signature, now, ohId, replayNonce))
          .isEqualTo(OutboundAuth.AuthResult.INVALID_SIGNATURE);
      assertThat(auth.verify(authKey, layout, unversioned, now, ohId, replayNonce))
          .isEqualTo(OutboundAuth.AuthResult.INVALID_SIGNATURE);
      assertThat(auth.verify(authKey, layout, version1, now, ohId, replayNonce))
          .isEqualTo(OutboundAuth.AuthResult.INVALID_SIGNATURE);
      assertThat(auth.verify(new byte[65], layout, signature, now, ohId, replayNonce))
          .as("the retired 65-byte brainpool key")
          .isEqualTo(OutboundAuth.AuthResult.INVALID_SIGNATURE);
      // none of the rejected attempts burnt the nonce; the valid one does, exactly once
      assertThat(auth.verify(authKey, layout, signature, now, ohId, replayNonce))
          .isEqualTo(OutboundAuth.AuthResult.OK);
      assertThat(auth.verify(authKey, layout, signature, now, ohId, replayNonce))
          .isEqualTo(OutboundAuth.AuthResult.REPLAY);
      assertThat(auth.verify(authKey, layout, signature, FIXED_TIMESTAMP, ohId, replayNonce))
          .as("the fixed timestamp itself is far outside the five-minute window")
          .isEqualTo(OutboundAuth.AuthResult.INVALID_TIMESTAMP);
    }
  }

  // ---------------------------------------------------------------------------------------------
  // the five request handlers
  // ---------------------------------------------------------------------------------------------

  private Status register(long expires, long timestamp, byte[] nonce, byte[] signature)
      throws Exception {
    Peer client = freshClient(); // registrations are rate limited per connection
    service.handleRegister(
        client,
        RegisterOhRequest.newBuilder()
            .setOhId(ByteString.copyFrom(REGISTERED_OH_ID))
            .setOhAuthPublicKey(ByteString.copyFrom(Fixtures.verifyKey(OWNER)))
            .setRequestedExpiresAt(expires)
            .setTimestampMs(timestamp)
            .setNonce(ByteString.copyFrom(nonce))
            .setSignature(ByteString.copyFrom(signature))
            .setOwnerSignature(ByteString.copyFrom(sign(ownerBytes(expires))))
            .build());
    return RegisterOhResponse.parseFrom(
            Fixtures.takeFrame(client, Command.OUTBOUND_REGISTER_OH_RES))
        .getStatus();
  }

  private void registerOwner() throws Exception {
    long now = System.currentTimeMillis();
    byte[] nonce = freshNonce();
    assertThat(
            register(
                now + 3_600_000,
                now,
                nonce,
                sign(registerBytes(REGISTERED_OH_ID, now + 3_600_000, now, nonce))))
        .isEqualTo(Status.OK);
  }

  @Test
  void registerAcceptsOnlyASignatureOverItsExactLayout() throws Exception {
    long now = System.currentTimeMillis();
    long expires = now + 3_600_000;
    byte[] nonce = freshNonce();

    assertThat(
            register(
                expires,
                now,
                nonce,
                sign(registerBytes(REGISTERED_OH_ID, expires + 1, now, nonce))))
        .as("signed with another requested_expires_at")
        .isEqualTo(Status.INVALID_SIGNATURE);
    assertThat(
            register(
                expires,
                now,
                nonce,
                sign(registerBytes(REGISTERED_OH_ID, expires, now + 1, nonce))))
        .as("signed with another timestamp")
        .isEqualTo(Status.INVALID_SIGNATURE);
    assertThat(
            register(
                expires,
                now,
                nonce,
                sign(registerBytes(REGISTERED_OH_ID, expires, now, Fixtures.counting(9, 16)))))
        .as("signed with another nonce")
        .isEqualTo(Status.INVALID_SIGNATURE);
    assertThat(
            register(
                expires,
                now,
                nonce,
                sign(registerBytes(Fixtures.counting(0xE1, 20), expires, now, nonce))))
        .as("signed for another oh_id")
        .isEqualTo(Status.INVALID_SIGNATURE);
    assertThat(
            register(
                expires,
                now,
                nonce,
                Reference.ed25519Sign(
                    Fixtures.seed(OWNER), registerBytes(REGISTERED_OH_ID, expires, now, nonce))))
        .as("signed without the version byte")
        .isEqualTo(Status.INVALID_SIGNATURE);

    assertThat(
            register(
                expires, now, nonce, sign(registerBytes(REGISTERED_OH_ID, expires, now, nonce))))
        .isEqualTo(Status.OK);
    assertThat(
            register(
                expires, now, nonce, sign(registerBytes(REGISTERED_OH_ID, expires, now, nonce))))
        .isEqualTo(Status.REPLAY);
    long stale = now - 6 * 60_000;
    byte[] otherNonce = freshNonce();
    assertThat(
            register(
                expires,
                stale,
                otherNonce,
                sign(registerBytes(REGISTERED_OH_ID, expires, stale, otherNonce))))
        .isEqualTo(Status.INVALID_TIMESTAMP);
  }

  private Status fetch(long timestamp, byte[] nonce, int limit, long cursor, byte[] signature)
      throws Exception {
    Peer client = freshClient();
    service.handleFetch(
        client,
        FetchRequest.newBuilder()
            .setOhId(ByteString.copyFrom(REGISTERED_OH_ID))
            .setLimit(limit)
            .setCursor(cursor)
            .setTimestampMs(timestamp)
            .setNonce(ByteString.copyFrom(nonce))
            .setSignature(ByteString.copyFrom(signature))
            .build());
    return FetchResponse.parseFrom(Fixtures.takeFrame(client, Command.OUTBOUND_FETCH_RES))
        .getStatus();
  }

  @Test
  void fetchAcceptsOnlyASignatureOverItsExactLayout() throws Exception {
    registerOwner();
    long now = System.currentTimeMillis();
    byte[] nonce = freshNonce();

    assertThat(fetch(now, nonce, 10, 0, sign(fetchBytes(REGISTERED_OH_ID, now, nonce, 11, 0))))
        .as("signed with another limit")
        .isEqualTo(Status.INVALID_SIGNATURE);
    assertThat(fetch(now, nonce, 10, 0, sign(fetchBytes(REGISTERED_OH_ID, now, nonce, 10, 1))))
        .as("signed with another cursor")
        .isEqualTo(Status.INVALID_SIGNATURE);
    assertThat(fetch(now, nonce, 10, 0, sign(plainBytes(CMD_FETCH, REGISTERED_OH_ID, now, nonce))))
        .as("signed without limit and cursor")
        .isEqualTo(Status.INVALID_SIGNATURE);
    assertThat(fetch(now, nonce, 10, 0, sign(fetchBytes(REGISTERED_OH_ID, now, nonce, 10, 0))))
        .isEqualTo(Status.OK);
    assertThat(fetch(now, nonce, 10, 0, sign(fetchBytes(REGISTERED_OH_ID, now, nonce, 10, 0))))
        .isEqualTo(Status.REPLAY);
  }

  private Status subscribe(long timestamp, byte[] nonce, byte[] signature) throws Exception {
    Peer client = freshClient();
    service.handleSubscribe(
        client,
        SubscribeRequest.newBuilder()
            .setOhId(ByteString.copyFrom(REGISTERED_OH_ID))
            .setTimestampMs(timestamp)
            .setNonce(ByteString.copyFrom(nonce))
            .setSignature(ByteString.copyFrom(signature))
            .build());
    return SubscribeResponse.parseFrom(Fixtures.takeFrame(client, Command.OUTBOUND_SUBSCRIBE_RES))
        .getStatus();
  }

  @Test
  void subscribeAcceptsOnlyASignatureOverItsExactLayout() throws Exception {
    registerOwner();
    long now = System.currentTimeMillis();
    byte[] nonce = freshNonce();

    assertThat(subscribe(now, nonce, sign(plainBytes(CMD_REVOKE, REGISTERED_OH_ID, now, nonce))))
        .as("a revoke signature is not a subscribe signature (command byte is signed)")
        .isEqualTo(Status.INVALID_SIGNATURE);
    assertThat(
            subscribe(
                now, nonce, sign(plainBytes(CMD_SUBSCRIBE, REGISTERED_OH_ID, now - 1, nonce))))
        .isEqualTo(Status.INVALID_SIGNATURE);
    assertThat(subscribe(now, nonce, sign(plainBytes(CMD_SUBSCRIBE, REGISTERED_OH_ID, now, nonce))))
        .isEqualTo(Status.OK);
  }

  private Status ackFetch(long acked, long timestamp, byte[] nonce, byte[] signature)
      throws Exception {
    Peer client = freshClient();
    service.handleAckFetch(
        client,
        AckFetchRequest.newBuilder()
            .setOhId(ByteString.copyFrom(REGISTERED_OH_ID))
            .setAckedSequenceId(acked)
            .setTimestampMs(timestamp)
            .setNonce(ByteString.copyFrom(nonce))
            .setSignature(ByteString.copyFrom(signature))
            .build());
    return AckFetchResponse.parseFrom(Fixtures.takeFrame(client, Command.OUTBOUND_ACK_FETCH_RES))
        .getStatus();
  }

  @Test
  void ackFetchAcceptsOnlyASignatureOverItsExactLayout() throws Exception {
    registerOwner();
    assertThat(service.depositMessage(OhId.fromBytes(REGISTERED_OH_ID), Fixtures.ascii("mail")))
        .isEqualTo(OutboundService.DepositResult.DEPOSITED);
    long now = System.currentTimeMillis();
    byte[] nonce = freshNonce();

    assertThat(ackFetch(1, now, nonce, sign(ackFetchBytes(REGISTERED_OH_ID, 2, now, nonce))))
        .as("signed with another acked_sequence_id")
        .isEqualTo(Status.INVALID_SIGNATURE);
    assertThat(
            ackFetch(1, now, nonce, sign(plainBytes(CMD_ACK_FETCH, REGISTERED_OH_ID, now, nonce))))
        .as("signed without the acked_sequence_id")
        .isEqualTo(Status.INVALID_SIGNATURE);
    assertThat(ackFetch(1, now, nonce, sign(ackFetchBytes(REGISTERED_OH_ID, 1, now, nonce))))
        .isEqualTo(Status.OK);
  }

  private Status revoke(long timestamp, byte[] nonce, byte[] signature) throws Exception {
    Peer client = freshClient();
    service.handleRevoke(
        client,
        RevokeOhRequest.newBuilder()
            .setOhId(ByteString.copyFrom(REGISTERED_OH_ID))
            .setTimestampMs(timestamp)
            .setNonce(ByteString.copyFrom(nonce))
            .setSignature(ByteString.copyFrom(signature))
            .build());
    return RevokeOhResponse.parseFrom(Fixtures.takeFrame(client, Command.OUTBOUND_REVOKE_OH_RES))
        .getStatus();
  }

  @Test
  void revokeAcceptsOnlyASignatureOverItsExactLayout() throws Exception {
    registerOwner();
    long now = System.currentTimeMillis();
    byte[] nonce = freshNonce();

    assertThat(revoke(now, nonce, sign(plainBytes(CMD_SUBSCRIBE, REGISTERED_OH_ID, now, nonce))))
        .as("a subscribe signature is not a revoke signature (command byte is signed)")
        .isEqualTo(Status.INVALID_SIGNATURE);
    assertThat(
            revoke(
                now,
                nonce,
                Reference.ed25519Sign(
                    Fixtures.seed("alice"),
                    Reference.concat(
                        new byte[] {0x02}, plainBytes(CMD_REVOKE, REGISTERED_OH_ID, now, nonce)))))
        .as("signed by somebody else")
        .isEqualTo(Status.INVALID_SIGNATURE);
    assertThat(revoke(now, nonce, sign(plainBytes(CMD_REVOKE, REGISTERED_OH_ID, now, nonce))))
        .isEqualTo(Status.OK);
    byte[] otherNonce = freshNonce();
    assertThat(
            revoke(
                now, otherNonce, sign(plainBytes(CMD_REVOKE, REGISTERED_OH_ID, now, otherNonce))))
        .as("the handle is gone")
        .isEqualTo(Status.NOT_FOUND);
  }
}
