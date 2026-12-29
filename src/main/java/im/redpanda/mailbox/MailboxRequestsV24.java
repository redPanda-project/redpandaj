package im.redpanda.mailbox;

import com.google.protobuf.ByteString;
import im.redpanda.core.ServerContext;
import im.redpanda.crypto.identity.DirectIdentity;
import im.redpanda.crypto.identity.OwnIdentity;
import im.redpanda.crypto.proto.CryptoProtoCodec;
import im.redpanda.crypto.proto.MalformedCryptoMessageException;
import im.redpanda.crypto.proto.SignatureBlock;
import im.redpanda.crypto.suite.SuiteRegistry;
import im.redpanda.mailbox.OutboundHandleStore.HandleRecord;
import im.redpanda.outbound.v1.AckFetchRequest;
import im.redpanda.outbound.v1.FetchRequest;
import im.redpanda.outbound.v1.RegisterOhRequest;
import im.redpanda.outbound.v1.RevokeOhRequest;
import im.redpanda.outbound.v1.Status;
import im.redpanda.outbound.v1.SubscribeRequest;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.InvalidKeyException;
import java.util.Optional;
import java.util.function.Consumer;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The requests of protocol 24, see {@code RegisterOhRequest} in outbound.proto: the owner is a
 * direct identity, and {@code auth_signature} covers its key set, the fingerprint of the node
 * asked, the oh_id, time, nonce and the fields of the request. The fields of protocol 23 are not
 * read.
 */
final class MailboxRequestsV24 implements MailboxRequests {

  private static final Logger logger = LoggerFactory.getLogger(MailboxRequestsV24.class);

  /**
   * While the node has no published identity, or no suites, no request can be checked: the sender
   * has to come again.
   */
  private static final Status NOT_READY = Status.RATE_LIMIT;

  private final ServerContext serverContext;

  /** The full fingerprint of this node, asked for every request. */
  private final Supplier<Optional<byte[]>> hostFingerprint;

  MailboxRequestsV24(ServerContext serverContext) {
    this.serverContext = serverContext;
    this.hostFingerprint =
        () ->
            Optional.ofNullable(serverContext.getOwnIdentity())
                .flatMap(OwnIdentity::speaker)
                .map(speaker -> speaker.fingerprint().bytes());
  }

  @Override
  public Registration register(
      OhId ohId, RegisterOhRequest req, long createdAtMs, long expiresAtMs) {
    SuiteRegistry registry = serverContext.getSuiteRegistry();
    if (registry == null) {
      return Registration.refused(NOT_READY);
    }
    DirectIdentity owner;
    try {
      owner = DirectIdentity.fromProto(registry, req.getAuthKeysList());
    } catch (InvalidKeyException e) {
      return Registration.refused(Status.BAD_REQUEST);
    }
    if (!ohId.equals(OhId.derivedFrom(owner.tlv()))) {
      return Registration.refused(Status.OH_ID_MISMATCH);
    }
    Check check =
        signed(
            "mailbox register",
            owner,
            ohId,
            req.getTimestampMs(),
            req.getNonce(),
            8,
            fields -> fields.putLong(req.getRequestedExpiresAt()),
            req.getAuthSignature());
    return new Registration(check, HandleRecord.ofKeySet(owner.tlv(), createdAtMs, expiresAtMs));
  }

  @Override
  public Check fetch(OhId ohId, HandleRecord handle, FetchRequest req) {
    return ofStoredKeys(
        "mailbox fetch",
        handle,
        ohId,
        req.getTimestampMs(),
        req.getNonce(),
        4 + 8,
        fields -> fields.putInt(req.getLimit()).putLong(req.getCursor()),
        req.getAuthSignature());
  }

  @Override
  public Check ack(OhId ohId, HandleRecord handle, AckFetchRequest req) {
    return ofStoredKeys(
        "mailbox ack",
        handle,
        ohId,
        req.getTimestampMs(),
        req.getNonce(),
        8,
        fields -> fields.putLong(req.getAckedSequenceId()),
        req.getAuthSignature());
  }

  @Override
  public Check revoke(OhId ohId, HandleRecord handle, RevokeOhRequest req) {
    return ofStoredKeys(
        "mailbox revoke",
        handle,
        ohId,
        req.getTimestampMs(),
        req.getNonce(),
        0,
        fields -> {},
        req.getAuthSignature());
  }

  @Override
  public Check subscribe(OhId ohId, HandleRecord handle, SubscribeRequest req) {
    return ofStoredKeys(
        "mailbox subscribe",
        handle,
        ohId,
        req.getTimestampMs(),
        req.getNonce(),
        0,
        fields -> {},
        req.getAuthSignature());
  }

  private Check ofStoredKeys(
      String context,
      HandleRecord handle,
      OhId ohId,
      long timestampMs,
      ByteString nonce,
      int fieldsLength,
      Consumer<ByteBuffer> fields,
      SignatureBlock signature) {
    SuiteRegistry registry = serverContext.getSuiteRegistry();
    if (registry == null) {
      return Check.refused(NOT_READY);
    }
    DirectIdentity owner;
    try {
      owner = DirectIdentity.fromTlv(registry, handle.getAuthKeys());
    } catch (InvalidKeyException e) {
      // a stored key set this build cannot use
      return Check.refused(Status.NOT_FOUND);
    }
    return signed(context, owner, ohId, timestampMs, nonce, fieldsLength, fields, signature);
  }

  private Check signed(
      String context,
      DirectIdentity owner,
      OhId ohId,
      long timestampMs,
      ByteString nonce,
      int fieldsLength,
      Consumer<ByteBuffer> fields,
      SignatureBlock signature) {
    Optional<byte[]> host = hostFingerprint.get();
    if (host.isEmpty()) {
      return Check.refused(NOT_READY);
    }
    byte[] tlv = owner.tlv();
    ByteBuffer message =
        ByteBuffer.allocate(
            2
                + tlv.length
                + host.get().length
                + ohId.length()
                + 8
                + 1
                + nonce.size()
                + fieldsLength);
    message.putShort((short) tlv.length).put(tlv).put(host.get());
    ohId.writeTo(message);
    message.putLong(timestampMs).put((byte) nonce.size()).put(nonce.toByteArray());
    fields.accept(message);
    return Check.signature(
        () -> {
          try {
            if (owner.verify(
                context.getBytes(StandardCharsets.US_ASCII),
                message.array(),
                CryptoProtoCodec.fromProto(signature))) {
              return true;
            }
          } catch (MalformedCryptoMessageException e) {
            // as any other signature that does not verify
          }
          logger.warn("OutboundAuth: signature verification failed ({})", context);
          return false;
        });
  }
}
