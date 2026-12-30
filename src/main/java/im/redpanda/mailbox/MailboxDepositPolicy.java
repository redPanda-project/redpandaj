package im.redpanda.mailbox;

import com.google.protobuf.ByteString;
import im.redpanda.core.ServerContext;
import im.redpanda.outbound.v1.Status;
import im.redpanda.proto.FlaschenpostPut;
import im.redpanda.routing.GMParser;
import im.redpanda.routing.OhForwarder;
import im.redpanda.transport.Peer;
import java.nio.channels.SocketChannel;
import lombok.extern.slf4j.Slf4j;

/**
 * Deposit / forward / routing-ack policy for an inbound {@code FLASCHENPOST_PUT} (MS01–MS06).
 *
 * <p>Extracted from {@code InboundCommandProcessor.handleFlaschenpostPut} (DDD review 2026-08-31,
 * §4/§6 Top-3): the wire parser owned the whole mailbox-domain policy — which packet is deposited
 * locally, which is forwarded toward the OH host, when a routing ack (R-ACK) is emitted and which
 * status a light client sees. The parser now only parses the frame and delegates here; this class
 * holds the policy and is wire-invariant (same bytes, same order, same log effects).
 *
 * <p><b>Placement:</b> the review names {@code OutboundService} as the target; T108 parked the
 * policy next to the forwarder instead, and T118 (#340) moved it here into the N-MAILBOX package.
 * It stays a class of its own rather than methods on {@code OutboundService}: the policy
 * orchestrates the routing context as well ({@link im.redpanda.routing.OhForwarder}, {@link
 * im.redpanda.routing.GMParser}), which is the {@code N-MAILBOX ──deposit──▶ N-ROUTING} edge of the
 * context map — {@code OutboundService} itself stays free of routing imports.
 *
 * <p>Policy order (do not reorder — the sender's status and the R-ACK depend on it):
 *
 * <ol>
 *   <li>explicit {@code oh_id} present and an {@code OutboundService} configured ⇒ authoritative
 *       path: validate {@code oh_id} / size / session tag / return path, try the local deposit,
 *       forward on {@code NOT_FOUND}, then emit the R-ACK and the opt-in status response;
 *   <li>otherwise the node-to-node garlic path: the empty-{@code oh_id} frame validation
 *       (REDPANDAJ-2DR), then {@link GMParser#parse}. The garlic destination is a node id and is
 *       never looked up as an {@code oh_id} (T144/TD094).
 * </ol>
 */
@Slf4j
public final class MailboxDepositPolicy {

  /** Largest content without oh_id that is taken and forwarded. */
  private static final int MAX_GARLIC_CONTENT_BYTES = 256 * 1024;

  private MailboxDepositPolicy() {}

  /**
   * Applies the deposit/forward/R-ACK policy to an already parsed {@code FlaschenpostPut}.
   *
   * @param serverContext context used for forwarding, R-ACKs and legacy garlic parsing
   * @param outboundService the local mailbox service, or {@code null} if this node runs without one
   *     (then only the legacy garlic path applies)
   * @param putMsg the parsed inbound message
   * @param peer the sending peer (receives the opt-in status response)
   */
  public static void handlePut(
      ServerContext serverContext,
      OutboundService outboundService,
      FlaschenpostPut putMsg,
      Peer peer) {
    if (peer != null && putMsg.getWantResponse() && peer.isLightClient()) {
      AnswerOrder.closingIfItThrows(
          peer, () -> apply(serverContext, outboundService, putMsg, peer));
    } else {
      apply(serverContext, outboundService, putMsg, peer);
    }
  }

  private static void apply(
      ServerContext serverContext,
      OutboundService outboundService,
      FlaschenpostPut putMsg,
      Peer peer) {
    ByteString contentBytes = putMsg.getContent();

    // MS01: Direct OH routing via explicit oh_id field.
    // MS02b: this path is authoritative — a packet with an explicit oh_id is deposited or
    // dropped (with an opt-in status response) and never falls through to the legacy garlic
    // parsing, which would misinterpret raw client payloads as GarlicMessages.
    ByteString ohIdBytes = putMsg.getOhId();
    if (!ohIdBytes.isEmpty() && outboundService != null) {
      // Validate OH id length before converting to a byte array to avoid large allocations
      if (ohIdBytes.size() != OhId.GARLIC_BYTES) {
        log.warn(
            "Received FlaschenpostPut with invalid oh_id length: {}, expected {}",
            ohIdBytes.size(),
            OhId.GARLIC_BYTES);
        respondToDeposit(outboundService, peer, putMsg, Status.BAD_REQUEST);
        return;
      }
      // Straight from the ByteString: the length was just checked against OhId's only accepted
      // length, so this cannot fail, and it keeps the single copy this method is careful about
      // everywhere else.
      OhId ohId = OhId.fromByteString(ohIdBytes);
      // Pre-check the size limit before any deposit/forward decision: an oversized payload is
      // rejected by every host node anyway, so forwarding it (and answering OK) would only waste
      // hops and mislead the sender. Checked on the ByteString so an oversized payload is never
      // copied into a second array just to be rejected (cf. oh_id above).
      if (contentBytes.size() > OutboundMailboxStore.MAX_ITEM_BYTES) {
        respondToDeposit(outboundService, peer, putMsg, Status.BAD_REQUEST);
        return;
      }
      // MS05: a reverse-garlic session tag arrives here when the final garlic hop was not the
      // OH host and forwarded the tagged deliver (OhForwarder). Empty for direct deposits.
      // Validate the size on the ByteString before materializing the array (cf. oh_id above).
      ByteString sessionTagBytes = putMsg.getSessionTag();
      if (sessionTagBytes.size() != 0
          && sessionTagBytes.size() != OutboundService.SESSION_TAG_BYTES) {
        respondToDeposit(outboundService, peer, putMsg, Status.BAD_REQUEST);
        return;
      }
      byte[] sessionTag = sessionTagBytes.toByteArray();
      // MS06: a return-path block arrives here when a CMD_DELIVER_ACKED deliver was forwarded
      // by a non-host final garlic hop (OhForwarder, like the MS05 session tag). Structurally
      // invalid blocks reject the deposit like an invalid session tag.
      ByteString returnPathBytes = putMsg.getReturnPath();
      AckPath returnPath = null;
      if (!returnPathBytes.isEmpty()) {
        if (returnPathBytes.size() > AckPath.maxSerializedLength(serverContext)) {
          respondToDeposit(outboundService, peer, putMsg, Status.BAD_REQUEST);
          return;
        }
        returnPath = AckPath.parseExact(serverContext, returnPathBytes.toByteArray());
        if (returnPath == null) {
          respondToDeposit(outboundService, peer, putMsg, Status.BAD_REQUEST);
          return;
        }
      }
      byte[] content = contentBytes.toByteArray();
      deposit(serverContext, outboundService, putMsg, peer, ohId, content, sessionTag, returnPath);
      return;
    }

    // Node-to-node garlic (GMParser/GarlicMessage) carries no oh_id: its 20-byte destination is a
    // node KademliaId, never a mailbox. T144/TD094 removed the fallback that looked that node id up
    // as an oh_id (shared namespace — a registered OH could shadow a node id and swallow garlic
    // addressed to it). Mailbox deposits always carry an explicit oh_id.
    // dropped, the connection stays
    if (contentBytes.size() > MAX_GARLIC_CONTENT_BYTES) {
      log.debug("dropping a garlic message of {} bytes, too large to forward", contentBytes.size());
      respondToDeposit(outboundService, peer, putMsg, Status.BAD_REQUEST);
      return;
    }
    byte[] content = contentBytes.toByteArray();

    // REDPANDAJ-2DR hardening: an empty oh_id falls into legacy garlic parsing, which was
    // written to only ever see GarlicMessage/GMAck bytes. A raw E2E-encrypted client payload can
    // collide with a known GMType id (e.g. 0x04 == ACK) and must be rejected explicitly instead
    // of silently dropped by GMParser.parse's defensive fallback — otherwise the sender never
    // learns the deposit failed and keeps retrying blindly. Scoped to the empty-oh_id case only:
    // a non-empty oh_id that fell through here because outboundService is unset must keep its
    // pre-existing (unconditional) legacy behavior, not be rejected as if it were this case.
    if (ohIdBytes.isEmpty() && !GMParser.isValidFrame(serverContext, content)) {
      log.warn(
          "Rejecting FlaschenpostPut with empty oh_id whose content is not a valid GM frame,"
              + " length: {}",
          content.length);
      respondToDeposit(outboundService, peer, putMsg, Status.BAD_REQUEST);
      return;
    }

    GMParser.parse(serverContext, content);
  }

  /**
   * The local deposit, or the forward if the OH is not here. R-ACK and response of a stored item
   * follow once it is durable; the response keeps its place among those of the connection.
   */
  private static void deposit(
      ServerContext serverContext,
      OutboundService outboundService,
      FlaschenpostPut putMsg,
      Peer peer,
      OhId ohId,
      byte[] content,
      byte[] sessionTag,
      AckPath returnPath) {
    boolean wanted = putMsg.getWantResponse() && peer.isLightClient();
    AnswerOrder.Answer answer = wanted ? outboundService.openPutResponse(peer) : null;
    SocketChannel connection = peer == null ? null : peer.getSocketChannel();
    // whether the answer is left to the deposit itself, which may still wait for the disk
    boolean later = false;
    boolean returned = false;
    try {
      later =
          outboundService.depositLater(
                  ohId,
                  content,
                  sessionTag,
                  (result, failure) -> {
                    if (failure != null) {
                      // a failed commit is logged once by the store
                      log.debug("FlaschenpostPut deposit failed", failure);
                      if (answer != null) {
                        answer.fail();
                      } else {
                        peer.closeAfterFailedCommand(connection);
                      }
                      return;
                    }
                    if (result != OutboundService.DepositResult.DEPOSITED) {
                      log.debug("FlaschenpostPut deposit not stored: {}", result);
                    }
                    boolean sent = false;
                    try {
                      if (returnPath != null) {
                        // MS06: this node made the final deposit decision — send the R-ACK
                        RoutingAckSender.sendFor(serverContext, returnPath, result);
                      }
                      if (answer != null) {
                        outboundService.sendFlaschenpostPutResponse(
                            answer, OutboundService.depositResultToStatus(result));
                      }
                      sent = true;
                    } finally {
                      if (answer != null) {
                        end(answer, sent);
                      }
                    }
                  })
              != OutboundService.DepositResult.NOT_FOUND;
      if (!later) {
        forwardDeposit(
            serverContext,
            outboundService,
            putMsg,
            peer,
            ohId,
            content,
            sessionTag,
            returnPath,
            answer);
      }
      returned = true;
    } finally {
      // whatever threw, the answers behind this one must not wait for it
      if (answer != null && !(later && returned)) {
        end(answer, returned);
      }
    }
  }

  /** Frees the place of an answer; after something was thrown, the connection is closed. */
  private static void end(AnswerOrder.Answer answer, boolean handled) {
    if (handled) {
      answer.skip();
    } else {
      answer.fail();
    }
  }

  private static void forwardDeposit(
      ServerContext serverContext,
      OutboundService outboundService,
      FlaschenpostPut putMsg,
      Peer peer,
      OhId ohId,
      byte[] content,
      byte[] sessionTag,
      AckPath returnPath,
      AnswerOrder.Answer answer) {
    // MS02b: not our OH — forward toward the host node (resolved via the DHT announce),
    // preserving the oh_id (and MS05 session tag / MS06 return path) on every hop.
    // Best-effort: OK means "accepted for forwarding".
    ByteString returnPathBytes = putMsg.getReturnPath();
    boolean accepted =
        OhForwarder.forward(
            serverContext,
            ohId,
            content,
            putMsg.getHopCount(),
            sessionTag,
            returnPathBytes.isEmpty() ? null : returnPathBytes.toByteArray(),
            peer == null ? null : peer.getKademliaId());
    if (!accepted && returnPath != null) {
      // final station for this packet (hop limit) and the OH is unknown here — tell the
      // sender the handle could not be resolved instead of leaving it to the timeout
      RoutingAckSender.send(serverContext, returnPath, RoutingAckSender.STATUS_HANDLE_EXPIRED);
    }
    if (answer != null) {
      outboundService.sendFlaschenpostPutResponse(answer, accepted ? Status.OK : Status.NOT_FOUND);
    }
  }

  /**
   * Sends the MS02b deposit status response, but only to directly connected light clients that
   * asked for it via {@code want_response}. Peers and legacy clients never receive command 158 —
   * their read loops would desync on an unknown command byte.
   */
  private static void respondToDeposit(
      OutboundService outboundService, Peer peer, FlaschenpostPut putMsg, Status status) {
    if (putMsg.getWantResponse() && peer.isLightClient() && outboundService != null) {
      outboundService.sendFlaschenpostPutResponse(peer, status);
    }
  }
}
