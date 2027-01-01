package im.redpanda.transport;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import im.redpanda.crypto.identity.DirectSigner;
import im.redpanda.crypto.proto.CryptoProtoCodec;
import im.redpanda.crypto.suite.Protocol24Suites;
import im.redpanda.identity.NodeId;
import im.redpanda.identity.crypt.SecureRandoms;
import im.redpanda.identity.crypt.Sha256Hash;
import im.redpanda.mailbox.OhId;
import im.redpanda.outbound.v1.AckFetchRequest;
import im.redpanda.outbound.v1.AckFetchResponse;
import im.redpanda.outbound.v1.FetchRequest;
import im.redpanda.outbound.v1.FetchResponse;
import im.redpanda.outbound.v1.Notify;
import im.redpanda.outbound.v1.RegisterOhRequest;
import im.redpanda.outbound.v1.RegisterOhResponse;
import im.redpanda.outbound.v1.RevokeOhRequest;
import im.redpanda.outbound.v1.RevokeOhResponse;
import im.redpanda.outbound.v1.Status;
import im.redpanda.outbound.v1.SubscribeRequest;
import im.redpanda.outbound.v1.SubscribeResponse;
import im.redpanda.transport.v24.CommandV24;
import im.redpanda.transport.v24.EstablishedV24;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

/** A light client with one mailbox, which speaks protocol 24 by hand. */
final class LightClientV24 implements AutoCloseable {

  /** The key of the mailbox; a second connection of the same app is given the same one. */
  final NodeId mailbox;

  final LinkTestNodes.RawClient raw;
  private final EstablishedV24 session;

  /** The keys of the mailbox of protocol 24, the same for the same {@link #mailbox}. */
  private final DirectSigner owner;

  private final byte[] host;

  /** The bodies of the commands this client has read, as the node sent them. */
  final List<byte[]> received = new ArrayList<>();

  LightClientV24(LinkTestNodes nodes, LinkTestNodes.Node node, NodeId mailbox)
      throws IOException, GeneralSecurityException {
    this(nodes, node, mailbox, 1);
  }

  /** As a client whose hello names this policy epoch. */
  LightClientV24(LinkTestNodes nodes, LinkTestNodes.Node node, NodeId mailbox, long epoch)
      throws IOException, GeneralSecurityException {
    this.mailbox = mailbox;
    owner =
        DirectSigner.fromSeed(
            Protocol24Suites.registry(), Sha256Hash.create(mailbox.getVerifyKeyBytes()).getBytes());
    host = node.speaker.fingerprint().bytes();
    raw = new LinkTestNodes.RawClient(node.port);
    session = nodes.lightClient(raw, List.of(CommandV24.PING.type()), false, epoch);
  }

  /** The public keys the mailbox is registered with, together and one by one. */
  List<byte[]> registrationKeys() {
    List<byte[]> keys = new ArrayList<>();
    keys.add(owner.identity().tlv());
    owner.identity().toProto().forEach(key -> keys.add(key.getKey().toByteArray()));
    return keys;
  }

  OhId ohId() {
    return OhId.derivedFrom(owner.identity().tlv());
  }

  void send(CommandV24 command, byte[] body) throws IOException, GeneralSecurityException {
    raw.send(session.seal(command.type(), body));
  }

  /** The body of the next command, which has to be {@code expected}. PINGs are answered. */
  byte[] next(CommandV24 expected) throws IOException, GeneralSecurityException {
    while (true) {
      EstablishedV24.Received received =
          session.receive(raw.next(session::accepts, session.minimumLength()));
      for (byte[] reply : received.reply()) {
        raw.send(reply);
      }
      if (received.kind() == EstablishedV24.Kind.COMMAND) {
        if (received.type() != expected.type()) {
          throw new AssertionError("expected " + expected + ", got " + (received.type() & 0xFF));
        }
        this.received.add(received.body());
        return received.body();
      }
    }
  }

  /** The next frame of any kind, with its reply already sent. */
  EstablishedV24.Received receive() throws IOException, GeneralSecurityException {
    EstablishedV24.Received received =
        session.receive(raw.next(session::accepts, session.minimumLength()));
    for (byte[] reply : received.reply()) {
      raw.send(reply);
    }
    if (received.kind() == EstablishedV24.Kind.COMMAND) {
      this.received.add(received.body());
    }
    return received;
  }

  /**
   * The types of the commands that arrive before the PONG of a PING sent now: all the node had to
   * send after what this client has sent so far.
   */
  List<Byte> commandsUntilPong() throws IOException, GeneralSecurityException {
    List<Byte> types = new ArrayList<>();
    // twice: what the node queues for a command goes out after the PONG of a PING read with it
    for (int round = 0; round < 2; round++) {
      send(CommandV24.PING, new byte[0]);
      for (EstablishedV24.Received received = receive();
          received.kind() != EstablishedV24.Kind.PONG;
          received = receive()) {
        if (received.kind() == EstablishedV24.Kind.COMMAND) {
          types.add(received.type());
        }
      }
    }
    return types;
  }

  Status register() throws IOException, GeneralSecurityException {
    long now = System.currentTimeMillis();
    long expires = now + 3_600_000;
    byte[] nonce = SecureRandoms.randomBytes(16);
    send(
        CommandV24.OUTBOUND_REGISTER_OH_REQ,
        RegisterOhRequest.newBuilder()
            .setOhId(ohId().toByteString())
            .addAllAuthKeys(owner.identity().toProto())
            .setRequestedExpiresAt(expires)
            .setTimestampMs(now)
            .setNonce(ByteString.copyFrom(nonce))
            .setAuthSignature(sign("mailbox register", now, nonce, 8, out -> out.putLong(expires)))
            .build()
            .toByteArray());
    return RegisterOhResponse.parseFrom(next(CommandV24.OUTBOUND_REGISTER_OH_RES)).getStatus();
  }

  Status subscribe() throws IOException, GeneralSecurityException {
    long now = System.currentTimeMillis();
    byte[] nonce = SecureRandoms.randomBytes(16);
    send(
        CommandV24.OUTBOUND_SUBSCRIBE_REQ,
        SubscribeRequest.newBuilder()
            .setOhId(ohId().toByteString())
            .setTimestampMs(now)
            .setNonce(ByteString.copyFrom(nonce))
            .setAuthSignature(sign("mailbox subscribe", now, nonce, 0, out -> {}))
            .build()
            .toByteArray());
    return SubscribeResponse.parseFrom(next(CommandV24.OUTBOUND_SUBSCRIBE_RES)).getStatus();
  }

  Notify notification() throws IOException, GeneralSecurityException {
    return Notify.parseFrom(next(CommandV24.OUTBOUND_NOTIFY));
  }

  /** The response to a fetch after {@code cursor}, as it came over the wire. */
  byte[] fetchBytes(int limit, long cursor) throws IOException, GeneralSecurityException {
    send(CommandV24.OUTBOUND_FETCH_REQ, fetchRequest(limit, cursor).toByteArray());
    return next(CommandV24.OUTBOUND_FETCH_RES);
  }

  /** A signed fetch of this mailbox at its node, not sent. */
  FetchRequest fetchRequest(int limit, long cursor) {
    long now = System.currentTimeMillis();
    byte[] nonce = SecureRandoms.randomBytes(16);
    return FetchRequest.newBuilder()
        .setOhId(ohId().toByteString())
        .setTimestampMs(now)
        .setNonce(ByteString.copyFrom(nonce))
        .setLimit(limit)
        .setCursor(cursor)
        .setAuthSignature(
            sign("mailbox fetch", now, nonce, 12, out -> out.putInt(limit).putLong(cursor)))
        .build();
  }

  Status revoke() throws IOException, GeneralSecurityException {
    long now = System.currentTimeMillis();
    byte[] nonce = SecureRandoms.randomBytes(16);
    send(
        CommandV24.OUTBOUND_REVOKE_OH_REQ,
        RevokeOhRequest.newBuilder()
            .setOhId(ohId().toByteString())
            .setTimestampMs(now)
            .setNonce(ByteString.copyFrom(nonce))
            .setAuthSignature(sign("mailbox revoke", now, nonce, 0, out -> {}))
            .build()
            .toByteArray());
    return RevokeOhResponse.parseFrom(next(CommandV24.OUTBOUND_REVOKE_OH_RES)).getStatus();
  }

  FetchResponse fetch(int limit, long cursor)
      throws InvalidProtocolBufferException, IOException, GeneralSecurityException {
    return FetchResponse.parseFrom(fetchBytes(limit, cursor));
  }

  Status ack(long sequence) throws IOException, GeneralSecurityException {
    long now = System.currentTimeMillis();
    byte[] nonce = SecureRandoms.randomBytes(16);
    send(
        CommandV24.OUTBOUND_ACK_FETCH_REQ,
        AckFetchRequest.newBuilder()
            .setOhId(ohId().toByteString())
            .setAckedSequenceId(sequence)
            .setTimestampMs(now)
            .setNonce(ByteString.copyFrom(nonce))
            .setAuthSignature(sign("mailbox ack", now, nonce, 8, out -> out.putLong(sequence)))
            .build()
            .toByteArray());
    return AckFetchResponse.parseFrom(next(CommandV24.OUTBOUND_ACK_FETCH_RES)).getStatus();
  }

  private im.redpanda.crypto.proto.SignatureBlock sign(
      String context, long now, byte[] nonce, int length, Consumer<ByteBuffer> fields) {
    byte[] tlv = owner.identity().tlv();
    ByteBuffer buffer =
        ByteBuffer.allocate(2 + tlv.length + 32 + ohId().length() + 8 + 1 + nonce.length + length);
    buffer.putShort((short) tlv.length).put(tlv).put(host);
    ohId().writeTo(buffer);
    buffer.putLong(now).put((byte) nonce.length).put(nonce);
    fields.accept(buffer);
    return CryptoProtoCodec.toProto(
        owner.sign(context.getBytes(StandardCharsets.US_ASCII), buffer.array()));
  }

  @Override
  public void close() throws IOException {
    raw.close();
  }
}
