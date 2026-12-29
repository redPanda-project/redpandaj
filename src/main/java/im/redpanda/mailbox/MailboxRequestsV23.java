package im.redpanda.mailbox;

import com.google.protobuf.ByteString;
import im.redpanda.core.Command;
import im.redpanda.mailbox.OutboundHandleStore.HandleRecord;
import im.redpanda.outbound.v1.AckFetchRequest;
import im.redpanda.outbound.v1.FetchRequest;
import im.redpanda.outbound.v1.RegisterOhRequest;
import im.redpanda.outbound.v1.RevokeOhRequest;
import im.redpanda.outbound.v1.SubscribeRequest;
import java.nio.ByteBuffer;

/**
 * The requests of protocol 23: an Ed25519 signature over {@code [CMD_BYTE | oh_id | fields |
 * timestamp | nonce]}, which {@link OutboundAuth} prefixes with the MS03 version byte.
 */
final class MailboxRequestsV23 implements MailboxRequests {

  private final OutboundAuth auth;

  MailboxRequestsV23(OutboundAuth auth) {
    this.auth = auth;
  }

  @Override
  public Registration register(
      OhId ohId, RegisterOhRequest req, long createdAtMs, long expiresAtMs) {
    byte[] nonce = req.getNonce().toByteArray();
    ByteBuffer signBuf = start(Command.OUTBOUND_REGISTER_OH_REQ, ohId, 8 + 8 + nonce.length);
    signBuf.putLong(req.getRequestedExpiresAt()).putLong(req.getTimestampMs()).put(nonce);
    byte[] key = req.getOhAuthPublicKey().toByteArray();
    return new Registration(
        signed(key, signBuf, req.getSignature()), new HandleRecord(key, createdAtMs, expiresAtMs));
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
