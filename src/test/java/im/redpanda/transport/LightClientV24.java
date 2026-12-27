package im.redpanda.transport;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import im.redpanda.core.Command;
import im.redpanda.identity.NodeId;
import im.redpanda.identity.crypt.SecureRandoms;
import im.redpanda.mailbox.OhId;
import im.redpanda.mailbox.OutboundAuth;
import im.redpanda.outbound.v1.AckFetchRequest;
import im.redpanda.outbound.v1.AckFetchResponse;
import im.redpanda.outbound.v1.FetchRequest;
import im.redpanda.outbound.v1.FetchResponse;
import im.redpanda.outbound.v1.Notify;
import im.redpanda.outbound.v1.RegisterOhRequest;
import im.redpanda.outbound.v1.RegisterOhResponse;
import im.redpanda.outbound.v1.Status;
import im.redpanda.outbound.v1.SubscribeRequest;
import im.redpanda.outbound.v1.SubscribeResponse;
import im.redpanda.transport.v24.CommandV24;
import im.redpanda.transport.v24.EstablishedV24;
import java.io.IOException;
import java.nio.ByteBuffer;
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

  LightClientV24(LinkTestNodes nodes, LinkTestNodes.Node node, NodeId mailbox)
      throws IOException, GeneralSecurityException {
    this(nodes, node, mailbox, 1);
  }

  /** As a client whose hello names this policy epoch. */
  LightClientV24(LinkTestNodes nodes, LinkTestNodes.Node node, NodeId mailbox, long epoch)
      throws IOException, GeneralSecurityException {
    this.mailbox = mailbox;
    raw = new LinkTestNodes.RawClient(node.port);
    session = nodes.lightClient(raw, List.of(CommandV24.PING.type()), false, epoch);
  }

  OhId ohId() {
    return OhId.fromBytes(mailbox.getKademliaId().getBytes());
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
    byte[] signature =
        sign(
            Command.OUTBOUND_REGISTER_OH_REQ,
            out -> out.putLong(expires).putLong(now).put(nonce),
            8 + 8 + nonce.length);
    send(
        CommandV24.OUTBOUND_REGISTER_OH_REQ,
        RegisterOhRequest.newBuilder()
            .setOhId(ohId().toByteString())
            .setOhAuthPublicKey(ByteString.copyFrom(mailbox.getVerifyKeyBytes()))
            .setRequestedExpiresAt(expires)
            .setTimestampMs(now)
            .setNonce(ByteString.copyFrom(nonce))
            .setSignature(ByteString.copyFrom(signature))
            .build()
            .toByteArray());
    return RegisterOhResponse.parseFrom(next(CommandV24.OUTBOUND_REGISTER_OH_RES)).getStatus();
  }

  Status subscribe() throws IOException, GeneralSecurityException {
    long now = System.currentTimeMillis();
    byte[] nonce = SecureRandoms.randomBytes(16);
    byte[] signature =
        sign(Command.OUTBOUND_SUBSCRIBE_REQ, out -> out.putLong(now).put(nonce), 8 + nonce.length);
    send(
        CommandV24.OUTBOUND_SUBSCRIBE_REQ,
        SubscribeRequest.newBuilder()
            .setOhId(ohId().toByteString())
            .setTimestampMs(now)
            .setNonce(ByteString.copyFrom(nonce))
            .setSignature(ByteString.copyFrom(signature))
            .build()
            .toByteArray());
    return SubscribeResponse.parseFrom(next(CommandV24.OUTBOUND_SUBSCRIBE_RES)).getStatus();
  }

  Notify notification() throws IOException, GeneralSecurityException {
    return Notify.parseFrom(next(CommandV24.OUTBOUND_NOTIFY));
  }

  /** The response to a fetch after {@code cursor}, as it came over the wire. */
  byte[] fetchBytes(int limit, long cursor) throws IOException, GeneralSecurityException {
    long now = System.currentTimeMillis();
    byte[] nonce = SecureRandoms.randomBytes(16);
    byte[] signature =
        sign(
            Command.OUTBOUND_FETCH_REQ,
            out -> out.putLong(now).put(nonce).putInt(limit).putLong(cursor),
            8 + nonce.length + 4 + 8);
    send(
        CommandV24.OUTBOUND_FETCH_REQ,
        FetchRequest.newBuilder()
            .setOhId(ohId().toByteString())
            .setTimestampMs(now)
            .setNonce(ByteString.copyFrom(nonce))
            .setLimit(limit)
            .setCursor(cursor)
            .setSignature(ByteString.copyFrom(signature))
            .build()
            .toByteArray());
    return next(CommandV24.OUTBOUND_FETCH_RES);
  }

  FetchResponse fetch(int limit, long cursor)
      throws InvalidProtocolBufferException, IOException, GeneralSecurityException {
    return FetchResponse.parseFrom(fetchBytes(limit, cursor));
  }

  Status ack(long sequence) throws IOException, GeneralSecurityException {
    long now = System.currentTimeMillis();
    byte[] nonce = SecureRandoms.randomBytes(16);
    byte[] signature =
        sign(
            Command.OUTBOUND_ACK_FETCH_REQ,
            out -> out.putLong(sequence).putLong(now).put(nonce),
            8 + 8 + nonce.length);
    send(
        CommandV24.OUTBOUND_ACK_FETCH_REQ,
        AckFetchRequest.newBuilder()
            .setOhId(ohId().toByteString())
            .setAckedSequenceId(sequence)
            .setTimestampMs(now)
            .setNonce(ByteString.copyFrom(nonce))
            .setSignature(ByteString.copyFrom(signature))
            .build()
            .toByteArray());
    return AckFetchResponse.parseFrom(next(CommandV24.OUTBOUND_ACK_FETCH_RES)).getStatus();
  }

  private byte[] sign(byte command, Consumer<ByteBuffer> fields, int length) {
    ByteBuffer buffer = ByteBuffer.allocate(2 + ohId().length() + length);
    buffer.put(OutboundAuth.SIGNING_VERSION_ED25519).put(command);
    ohId().writeTo(buffer);
    fields.accept(buffer);
    return mailbox.sign(buffer.array());
  }

  @Override
  public void close() throws IOException {
    raw.close();
  }
}
