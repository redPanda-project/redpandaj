package im.redpanda.routing;

import im.redpanda.core.ServerContext;
import im.redpanda.crypto.suite.OnionSuite;
import im.redpanda.crypto.suite.Protocol23Suites;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.crypt.SecureRandoms;
import im.redpanda.mailbox.AckPath;
import im.redpanda.mailbox.OhId;
import im.redpanda.mailbox.OutboundService;
import im.redpanda.mailbox.ReturnPath;
import im.redpanda.mailbox.ReturnPathV24;
import im.redpanda.mailbox.RoutingAckSender;
import java.nio.ByteBuffer;
import java.security.GeneralSecurityException;
import java.util.List;
import lombok.extern.slf4j.Slf4j;

/**
 * Shared reverse-garlic dispatch: sends an arbitrary payload back to a sender through the
 * sender-chosen {@link ReturnPath} as a standard MS04 onion whose innermost {@code
 * CMD_DELIVER_TAGGED} layer lands in the sender's own OH mailbox under the ack session tag.
 *
 * <p>This is the mechanism MS06 R-ACKs use ({@link RoutingAckSender}) and that T43 reuses to return
 * a channel-rendezvous record to a DHT-fremd light client (the answer to a {@code record_lookup}).
 * Best-effort and fire-and-forget like the rest of the flaschenpost layer: build or routing
 * failures are logged and dropped, there are no retries. With {@code hop_count = 0} this node acts
 * as the final station itself (local deposit into the ack OH, MS02b-forwarding if the OH is
 * remote).
 */
@Slf4j
public final class ReverseGarlic {

  private ReverseGarlic() {}

  /**
   * Sends {@code payload} back along {@code returnPath}. The payload is deposited into the ack OH
   * as a tagged MailItem; the sender correlates it with its request via the ack session tag it
   * chose.
   */
  public static void sendTaggedPayload(
      ServerContext serverContext, ReturnPath returnPath, byte[] payload) {
    List<ReturnPath.Hop> hops = returnPath.hops();
    if (hops.isEmpty()) {
      deliverLocally(serverContext, returnPath.ackOhId(), returnPath.ackSessionTag(), payload);
      return;
    }
    if (!tryAcquireReflection(serverContext)) {
      return;
    }
    byte[] packet;
    try {
      packet = buildOnion(Protocol23Suites.onion(), returnPath, payload);
    } catch (GeneralSecurityException | IllegalArgumentException e) {
      log.debug("failed to build reverse-garlic onion, dropping: {}", e.getMessage());
      return;
    }
    GarlicRouter.routeToNextHop(serverContext, hops.get(0).kademliaId(), packet, 0);
  }

  /** Sends {@code payload} back along a return path of either protocol. */
  public static void answer(ServerContext serverContext, AckPath path, byte[] payload) {
    switch (path) {
      case ReturnPath old -> sendTaggedPayload(serverContext, old, payload);
      case ReturnPathV24 v24 -> ReverseGarlicV24.sendTaggedPayload(serverContext, v24, payload);
    }
  }

  /** Whether an answer can go along {@code path} now; a path of protocol 23 always can. */
  static boolean isUsable(ServerContext serverContext, AckPath path) {
    return !(path instanceof ReturnPathV24 v24) || ReverseGarlicV24.isUsable(serverContext, v24);
  }

  /** Takes a token of the reflection rate limit, for a payload that goes out to a hop. */
  static boolean tryAcquireReflection(ServerContext serverContext) {
    boolean admitted =
        serverContext
            .getRoutingState()
            .getReflectionRateLimiter()
            .tryAcquire(System.currentTimeMillis());
    if (!admitted) {
      log.debug("reverse-garlic emission rate limit reached, dropping payload");
    }
    return admitted;
  }

  /** Deposits the payload on this node (hop_count = 0), MS02b-forwarding if the OH is remote. */
  static void deliverLocally(
      ServerContext serverContext, OhId ackOhId, byte[] ackSessionTag, byte[] payload) {
    OutboundService outboundService = serverContext.getOutboundService();
    if (outboundService == null) {
      return;
    }
    OutboundService.DepositResult decided =
        outboundService.depositLater(
            ackOhId,
            payload,
            ackSessionTag,
            (result, failure) -> {
              if (failure != null) {
                log.debug("deposit of a reverse-garlic payload failed", failure);
              } else if (result != OutboundService.DepositResult.DEPOSITED) {
                log.debug("reverse-garlic payload not stored locally: {}", result);
              }
            });
    if (decided == OutboundService.DepositResult.NOT_FOUND) {
      OhForwarder.forward(serverContext, ackOhId, payload, 0, ackSessionTag);
    }
  }

  /**
   * Builds the packet exactly like a client-side MS04 send: innermost {@code CMD_DELIVER_TAGGED}
   * layer for the last hop, wrapped in {@code CMD_FORWARD} layers along the return path in reverse
   * order.
   */
  static byte[] buildOnion(OnionSuite suite, ReturnPath returnPath, byte[] payload)
      throws GeneralSecurityException {
    List<ReturnPath.Hop> hops = returnPath.hops();
    ReturnPath.Hop last = hops.get(hops.size() - 1);

    byte[] body =
        FlaschenpostV2.encryptLayer(
            suite,
            suite.keyAgreement().publicKey(last.encryptionPub()),
            last.kademliaId(),
            deliverTaggedLayer(returnPath.ackOhId(), returnPath.ackSessionTag(), payload));

    for (int i = hops.size() - 2; i >= 0; i--) {
      ReturnPath.Hop hop = hops.get(i);
      byte[] forward = forwardLayer(hops.get(i + 1).kademliaId(), body);
      body =
          FlaschenpostV2.encryptLayer(
              suite,
              suite.keyAgreement().publicKey(hop.encryptionPub()),
              hop.kademliaId(),
              forward);
    }
    return FlaschenpostV2.buildPacket(
        suite, SecureRandoms.nextInt(), hops.get(0).kademliaId(), body);
  }

  /** The innermost layer plaintext: {@code CMD_DELIVER_TAGGED} into the sender's mailbox. */
  static byte[] deliverTaggedLayer(OhId ackOhId, byte[] ackSessionTag, byte[] payload) {
    ByteBuffer deliver =
        ByteBuffer.allocate(
            1 + KademliaId.ID_LENGTH_BYTES + FlaschenpostV2.SESSION_TAG_LEN + 4 + payload.length);
    deliver.put(FlaschenpostV2.CMD_DELIVER_TAGGED);
    ackOhId.writeTo(deliver);
    deliver.put(ackSessionTag);
    deliver.putInt(payload.length);
    deliver.put(payload);
    return deliver.array();
  }

  /** A relay's layer plaintext: {@code CMD_FORWARD} of the body to the next hop. */
  static byte[] forwardLayer(KademliaId nextHop, byte[] body) {
    ByteBuffer forward = ByteBuffer.allocate(1 + KademliaId.ID_LENGTH_BYTES + body.length);
    forward.put(FlaschenpostV2.CMD_FORWARD);
    forward.put(nextHop.getBytes());
    forward.put(body);
    return forward.array();
  }
}
