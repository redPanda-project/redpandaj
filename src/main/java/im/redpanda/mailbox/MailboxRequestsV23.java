package im.redpanda.mailbox;

import com.google.protobuf.ByteString;
import im.redpanda.core.Command;
import im.redpanda.identity.KademliaId;
import im.redpanda.mailbox.OutboundHandleStore.HandleRecord;
import im.redpanda.outbound.v1.AckFetchRequest;
import im.redpanda.outbound.v1.FetchRequest;
import im.redpanda.outbound.v1.RegisterOhRequest;
import im.redpanda.outbound.v1.RevokeOhRequest;
import im.redpanda.outbound.v1.Status;
import im.redpanda.outbound.v1.SubscribeRequest;
import java.nio.ByteBuffer;
import java.util.function.BooleanSupplier;

/**
 * The requests of protocol 23: an Ed25519 signature over {@code [CMD_BYTE | oh_id | fields |
 * timestamp | nonce]}, which {@link OutboundAuth} prefixes with the MS03 version byte.
 *
 * <p>A mailbox is registered only under the id derived from its key, and with the signature of that
 * key over the id, this node and the expiry (see {@link OwnerProof}).
 */
final class MailboxRequestsV23 implements MailboxRequests {

  private final OutboundAuth auth;

  /** The node id an owner signature has to name. */
  private final KademliaId ownNodeId;

  MailboxRequestsV23(OutboundAuth auth, KademliaId ownNodeId) {
    this.auth = auth;
    this.ownNodeId = ownNodeId;
  }

  @Override
  public Registration register(
      OhId ohId, RegisterOhRequest req, long createdAtMs, long expiresAtMs) {
    byte[] key = req.getOhAuthPublicKey().toByteArray();
    // refused before the store is looked at
    if (!OhId.derivedFrom(key).equals(ohId)) {
      return Registration.refused(Status.OH_ID_MISMATCH);
    }
    byte[] nonce = req.getNonce().toByteArray();
    long requestedExpires = req.getRequestedExpiresAt();
    ByteBuffer signBuf = start(Command.OUTBOUND_REGISTER_OH_REQ, ohId, 8 + 8 + nonce.length);
    signBuf.putLong(requestedExpires).putLong(req.getTimestampMs()).put(nonce);
    BooleanSupplier requestSigned = signed(key, signBuf, req.getSignature()).signed();
    byte[] ownerSignature = req.getOwnerSignature().toByteArray();
    // without the owner signature the mailbox could not be resolved, so nothing is stored; the
    // signed expiry is the requested one, not the clamped one
    Check check =
        Check.signature(
            () ->
                requestSigned.getAsBoolean()
                    && OutboundAuth.isOwnerSignature(
                        key, ohId, ownNodeId, requestedExpires, ownerSignature));
    return new Registration(
        check,
        new HandleRecord(
            key, createdAtMs, expiresAtMs, ownerSignature, requestedExpires, ownNodeId.getBytes()));
  }

  /**
   * A handle under the derived id without an owner signature for this node cannot be announced. A
   * handle under another id only needs the signature of its stored key.
   */
  @Override
  public boolean lacksOwnerSignature(OhId ohId, HandleRecord handle) {
    return !handle.isSignedFor(ownNodeId)
        && OhId.derivedFrom(handle.getOhAuthPublicKey()).equals(ohId);
  }

  @Override
  public Check fetch(OhId ohId, HandleRecord handle, FetchRequest req) {
    byte[] nonce = req.getNonce().toByteArray();
    ByteBuffer signBuf = start(Command.OUTBOUND_FETCH_REQ, ohId, 8 + nonce.length + 4 + 8);
    // limit is int32, cursor is int64 (used as afterSequence)
    signBuf.putLong(req.getTimestampMs()).put(nonce).putInt(req.getLimit());
    signBuf.putLong(req.getCursor());
    return signed(handle.getOhAuthPublicKey(), signBuf, req.getSignature());
  }

  @Override
  public Check ack(OhId ohId, HandleRecord handle, AckFetchRequest req) {
    byte[] nonce = req.getNonce().toByteArray();
    ByteBuffer signBuf = start(Command.OUTBOUND_ACK_FETCH_REQ, ohId, 8 + 8 + nonce.length);
    signBuf.putLong(req.getAckedSequenceId()).putLong(req.getTimestampMs()).put(nonce);
    return signed(handle.getOhAuthPublicKey(), signBuf, req.getSignature());
  }

  @Override
  public Check revoke(OhId ohId, HandleRecord handle, RevokeOhRequest req) {
    byte[] nonce = req.getNonce().toByteArray();
    ByteBuffer signBuf = start(Command.OUTBOUND_REVOKE_OH_REQ, ohId, 8 + nonce.length);
    signBuf.putLong(req.getTimestampMs()).put(nonce);
    return signed(handle.getOhAuthPublicKey(), signBuf, req.getSignature());
  }

  @Override
  public Check subscribe(OhId ohId, HandleRecord handle, SubscribeRequest req) {
    byte[] nonce = req.getNonce().toByteArray();
    ByteBuffer signBuf = start(Command.OUTBOUND_SUBSCRIBE_REQ, ohId, 8 + nonce.length);
    signBuf.putLong(req.getTimestampMs()).put(nonce);
    return signed(handle.getOhAuthPublicKey(), signBuf, req.getSignature());
  }

  private static ByteBuffer start(byte command, OhId ohId, int rest) {
    ByteBuffer signBuf = ByteBuffer.allocate(1 + ohId.length() + rest);
    signBuf.put(command);
    ohId.writeTo(signBuf);
    return signBuf;
  }

  private Check signed(byte[] key, ByteBuffer signingBytes, ByteString signature) {
    byte[] bytes = signature.toByteArray();
    return Check.signature(() -> auth.verifySignature(key, signingBytes.array(), bytes));
  }
}
