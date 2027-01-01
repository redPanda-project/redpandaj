package im.redpanda.transport;

import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import im.redpanda.core.ServerContext;
import im.redpanda.crypto.proto.CryptoProtoCodec;
import im.redpanda.crypto.proto.MalformedCryptoMessageException;
import im.redpanda.dht.KademliaCommandHandler;
import im.redpanda.identity.KademliaId;
import im.redpanda.mailbox.OhId;
import im.redpanda.mailbox.OutboundCommandHandler;
import im.redpanda.outbound.v1.AckFetchRequest;
import im.redpanda.outbound.v1.FetchRequest;
import im.redpanda.outbound.v1.RegisterOhRequest;
import im.redpanda.outbound.v1.RevokeOhRequest;
import im.redpanda.outbound.v1.SubscribeRequest;
import im.redpanda.proto.FlaschenpostPut;
import im.redpanda.proto.JobAck;
import im.redpanda.proto.KademliaGet;
import im.redpanda.proto.KademliaGetAnswer;
import im.redpanda.proto.KademliaStore;
import im.redpanda.routing.FlaschenpostCommandHandler;
import im.redpanda.transport.v24.CommandV24;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * What the commands of protocol 24 do: a table from type to handler, with the handler methods of
 * {@link InboundCommandProcessor}. {@code PING} and {@code PONG} are the link's own. A command
 * without a handler is skipped; a later feature adds its own with {@link #register}. {@code
 * REQUEST_PEERLIST} and {@code POLICY_REQUEST} with a body are skipped before their handler.
 *
 * <p>Handlers run as tasks of the link the command came on. A body that cannot be read, or has a
 * value a handler refuses with an {@link IllegalArgumentException} (an id of the wrong length), is
 * skipped; anything else a handler throws closes that link. An {@link IllegalArgumentException}
 * that does not come from reading an id may be a fault of this node and is logged as a warning, at
 * most once per {@link #WARN_INTERVAL_NANOS}.
 */
final class CommandDispatcherV24 {

  private static final Logger logger = LogManager.getLogger();

  static final long WARN_INTERVAL_NANOS = TimeUnit.MINUTES.toNanos(10);

  private final AtomicLong nextWarnNanos = new AtomicLong(System.nanoTime());

  /**
   * One received command.
   *
   * @param link the link it came on
   * @param peer the peer of the sender, the one the peer list and the jobs know
   * @param answer the peer whose frames go out on {@code link}: for every answer
   */
  record Request(LinkV24 link, Peer peer, Peer answer, byte[] body) {}

  @FunctionalInterface
  interface Handler {
    void handle(Request request)
        throws InvalidProtocolBufferException, MalformedCryptoMessageException;
  }

  /** A handler of the form {@link InboundCommandProcessor} knows. */
  @FunctionalInterface
  private interface PeerHandler {
    void handle(Peer peer, byte[] payload) throws InvalidProtocolBufferException;
  }

  /**
   * @param body an instance of the protobuf message of the body, or null if it is none
   */
  private record Row(Message body, Handler handler) {}

  private final Map<CommandV24, Row> rows = new ConcurrentHashMap<>();

  CommandDispatcherV24(ServerContext serverContext) {
    KademliaCommandHandler kademlia = new KademliaCommandHandler(serverContext);
    FlaschenpostCommandHandler flaschenpost =
        new FlaschenpostCommandHandler(serverContext, serverContext.getOutboundService());
    OutboundCommandHandler outbound =
        new OutboundCommandHandler(serverContext.getOutboundService());

    answering(
        CommandV24.KADEMLIA_STORE,
        KademliaStore.getDefaultInstance(),
        kademlia::handleKademliaStore);
    answering(
        CommandV24.KADEMLIA_GET, KademliaGet.getDefaultInstance(), kademlia::handleKademliaGet);
    // these two are matched to a job, which knows the peer of the node
    register(
        CommandV24.KADEMLIA_GET_ANSWER,
        KademliaGetAnswer.getDefaultInstance(),
        request -> kademlia.handleKademliaGetAnswer(request.peer(), request.body()));
    register(
        CommandV24.JOB_ACK,
        JobAck.getDefaultInstance(),
        request -> kademlia.handleJobAck(request.peer(), request.body()));

    answering(
        CommandV24.FLASCHENPOST_PUT, FlaschenpostPut.getDefaultInstance(), flaschenpost::handlePut);
    answering(CommandV24.FLASCHENPOST_V2, null, (peer, body) -> flaschenpost.handleV2(body));

    answering(
        CommandV24.OUTBOUND_REGISTER_OH_REQ,
        RegisterOhRequest.getDefaultInstance(),
        outbound::handleRegister);
    answering(
        CommandV24.OUTBOUND_FETCH_REQ, FetchRequest.getDefaultInstance(), outbound::handleFetch);
    answering(
        CommandV24.OUTBOUND_REVOKE_OH_REQ,
        RevokeOhRequest.getDefaultInstance(),
        outbound::handleRevoke);
    answering(
        CommandV24.OUTBOUND_ACK_FETCH_REQ,
        AckFetchRequest.getDefaultInstance(),
        outbound::handleAckFetch);
    answering(
        CommandV24.OUTBOUND_SUBSCRIBE_REQ,
        SubscribeRequest.getDefaultInstance(),
        outbound::handleSubscribe);
  }

  private void answering(CommandV24 command, Message body, PeerHandler handler) {
    register(command, body, request -> handler.handle(request.answer(), request.body()));
  }

  /**
   * Sets the handler of a command, replacing any.
   *
   * @param body an instance of the protobuf message of the body, checked by the reading rules
   *     before the handler runs; null if the body is no protobuf message or empty
   */
  void register(CommandV24 command, Message body, Handler handler) {
    rows.put(command, new Row(body, handler));
  }

  /** The commands that have a handler. */
  Set<CommandV24> handled() {
    return Set.copyOf(rows.keySet());
  }

  private static boolean hasNoBody(byte type) {
    return type == CommandV24.REQUEST_PEERLIST.type() || type == CommandV24.POLICY_REQUEST.type();
  }

  /**
   * Runs the handler of one command.
   *
   * @return false if the command was skipped: no handler, a body that cannot be read or a value
   *     that is refused
   */
  boolean dispatch(LinkV24 link, byte type, Peer peer, Peer answer, byte[] body) {
    Row row = CommandV24.of(type).map(rows::get).orElse(null);
    if (row == null || (body.length > 0 && hasNoBody(type))) {
      logger.debug("no handler for command {} with this body, skipped", type & 0xFF);
      return false;
    }
    try {
      if (row.body() != null) {
        CryptoProtoCodec.requireWellFormed(row.body(), body);
      }
      row.handler().handle(new Request(link, peer, answer, body));
      return true;
    } catch (InvalidProtocolBufferException | MalformedCryptoMessageException e) {
      logger.debug("malformed body of command {}, skipped", type & 0xFF, e);
      return false;
    } catch (IllegalArgumentException e) {
      refused(type, e);
      return false;
    }
  }

  /** Never logs the message of {@code e}, which may hold the bytes of the other side. */
  private void refused(byte type, IllegalArgumentException e) {
    long now = System.nanoTime();
    long next = nextWarnNanos.get();
    if (!isFromReadingAnId(e)
        && now - next >= 0
        && nextWarnNanos.compareAndSet(next, now + WARN_INTERVAL_NANOS)) {
      Throwable trace = new IllegalArgumentException("message left out");
      trace.setStackTrace(e.getStackTrace());
      logger.warn("command {} failed, skipped", type & 0xFF, trace);
    } else {
      logger.debug("command {} with a value that is refused, skipped", type & 0xFF);
    }
  }

  private static boolean isFromReadingAnId(IllegalArgumentException e) {
    StackTraceElement[] trace = e.getStackTrace();
    return trace.length > 0
        && (trace[0].getClassName().equals(KademliaId.class.getName())
            || trace[0].getClassName().equals(OhId.class.getName()));
  }
}
