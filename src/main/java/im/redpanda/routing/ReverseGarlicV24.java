package im.redpanda.routing;

import im.redpanda.core.NodePolicy;
import im.redpanda.core.ServerContext;
import im.redpanda.crypto.suite.OnionSuite;
import im.redpanda.crypto.suite.SuiteRegistry;
import im.redpanda.identity.crypt.SecureRandoms;
import im.redpanda.mailbox.ReturnPath;
import im.redpanda.mailbox.ReturnPathV24;
import java.security.GeneralSecurityException;
import java.util.List;
import lombok.extern.slf4j.Slf4j;

/**
 * {@link ReverseGarlic} of protocol 24: sends a payload back along a {@link ReturnPathV24} as an
 * {@link OnionPacketV24} under the suite of the path.
 *
 * <p>Both formats share the reflection rate limit of {@link ReverseGarlic}.
 */
@Slf4j
public final class ReverseGarlicV24 {

  private ReverseGarlicV24() {}

  /**
   * Sends {@code payload} back along {@code returnPath}, tagged with its ack session tag. The
   * payload is dropped if, at this moment, the path is not valid or the policy does not accept its
   * suite; this holds for a path without hops as well.
   */
  public static void sendTaggedPayload(
      ServerContext serverContext, ReturnPathV24 returnPath, byte[] payload) {
    if (!isUsable(serverContext, returnPath)) {
      return;
    }
    List<ReturnPath.Hop> hops = returnPath.hops();
    if (hops.isEmpty()) {
      ReverseGarlic.deliverLocally(
          serverContext, returnPath.ackOhId(), returnPath.ackSessionTag(), payload);
      return;
    }
    if (!ReverseGarlic.tryAcquireReflection(serverContext)) {
      return;
    }
    byte[] packet;
    try {
      packet = buildOnion(returnPath, payload);
    } catch (GeneralSecurityException | IllegalArgumentException e) {
      log.debug("failed to build reverse-garlic onion, dropping: {}", e.getMessage());
      return;
    }
    GarlicRouter.routeToNextHop(serverContext, hops.get(0).kademliaId(), packet, 0);
  }

  /** Whether, at this moment, the path is valid and the policy accepts its suite. */
  static boolean isUsable(ServerContext serverContext, ReturnPathV24 returnPath) {
    SuiteRegistry suites = serverContext.getSuiteRegistry();
    NodePolicy policy = serverContext.getNodePolicy();
    if (suites == null || policy == null) {
      log.debug("no crypto policy, return path not used");
      return false;
    }
    if (!returnPath.isValidAt(suites, System.currentTimeMillis() / 1000)) {
      log.debug("return path expired or too far ahead, not used");
      return false;
    }
    if (!policy.view().accepts(returnPath.suite())) {
      log.debug("suite of the return path not accepted, not used");
      return false;
    }
    return true;
  }

  /** The layers of {@link ReverseGarlic#buildOnion}, sealed and framed for protocol 24. */
  private static byte[] buildOnion(ReturnPathV24 returnPath, byte[] payload)
      throws GeneralSecurityException {
    return wrap(
        returnPath.suite(),
        returnPath.hops(),
        ReverseGarlic.deliverTaggedLayer(
            returnPath.ackOhId(), returnPath.ackSessionTag(), payload));
  }

  /**
   * A packet over {@code hops}: {@code innermost} is the layer of the last one, the layers around
   * it forward.
   *
   * @throws IllegalArgumentException if it does not fit into a cell of the suite
   */
  static byte[] wrap(OnionSuite suite, List<ReturnPath.Hop> hops, byte[] innermost)
      throws GeneralSecurityException {
    byte[] plaintext = innermost;
    byte[] body = null;
    for (int i = hops.size() - 1; i >= 0; i--) {
      ReturnPath.Hop hop = hops.get(i);
      if (body != null) {
        plaintext = ReverseGarlic.forwardLayer(hops.get(i + 1).kademliaId(), body);
      }
      body =
          OnionPacketV24.encryptLayer(
              suite,
              suite.keyAgreement().publicKey(hop.encryptionPub()),
              hop.kademliaId(),
              plaintext);
    }
    return OnionPacketV24.buildPacket(
        suite, SecureRandoms.nextInt(), hops.get(0).kademliaId(), body);
  }
}
