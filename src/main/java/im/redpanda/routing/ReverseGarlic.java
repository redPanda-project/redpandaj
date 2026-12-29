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
import java.util.Objects;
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

  /**
   * Global rate limiter for hop-carrying reverse-garlic emission (L1, bug hunt 2026-07-26).
   *
   * <p>The return-path hop descriptors are chosen entirely by the sender and never validated
   * against the relays' real keys, so a deposit with a crafted return path makes this node emit an
   * onion packet at an address of the attacker's choosing — bounded reflection. Amplification is
   * already low (at most {@link ReturnPath#MAX_HOPS} hops, one ack-sized packet per deposit,
   * fire-and-forget), but nothing capped the *rate* of attacker-driven emission. A single global
   * bucket bounds it, following the same pattern as the record-store and record-lookup limiters in
   * {@link GarlicRouter}: an unattributable garlic-wrapped path gets a global cap, not a per-source
   * one.
   *
   * <p>Only the hop-carrying path is limited. With {@code hop_count = 0} this node is the final
   * station itself — a local mailbox deposit or a normal MS02b forward toward the ack OH host, no
   * sender-chosen destination and therefore no reflection — so the common direct-deposit R-ACK is
   * never dropped by this.
   */
  private static volatile RecordStoreRateLimiter reflectionRateLimiter =
      new RecordStoreRateLimiter(
          RecordStoreRateLimiter.DEFAULT_CAPACITY,
          RecordStoreRateLimiter.DEFAULT_REFILL_INTERVAL_MS,
          System.currentTimeMillis());

  private ReverseGarlic() {}

  /**
   * Test-only hook: swaps the reflection rate limiter for a small, deterministic bucket so tests
   * can exercise exhaustion without wall-clock timing. Returns the previous instance so the caller
   * can restore it.
   */
  static RecordStoreRateLimiter swapReflectionRateLimiterForTest(RecordStoreRateLimiter limiter) {
    RecordStoreRateLimiter previous = reflectionRateLimiter;
    reflectionRateLimiter = Objects.requireNonNull(limiter);
    return previous;
  }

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
    if (!tryAcquireReflection()) {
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
  static boolean tryAcquireReflection() {
    boolean admitted = reflectionRateLimiter.tryAcquire(System.currentTimeMillis());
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
