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
 * {@link OnionPacketV24} under the suite of the path. It has no caller yet.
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
    SuiteRegistry suites = serverContext.getSuiteRegistry();
    NodePolicy policy = serverContext.getNodePolicy();
    if (suites == null || policy == null) {
      log.debug("no crypto policy, dropping reverse-garlic payload");
      return;
    }
    if (!returnPath.isValidAt(suites, System.currentTimeMillis() / 1000)) {
      log.debug("return path expired or too far ahead, dropping payload");
      return;
    }
    if (!policy.view().accepts(returnPath.suite())) {
      log.debug("suite of the return path not accepted, dropping payload");
      return;
    }
    List<ReturnPath.Hop> hops = returnPath.hops();
    if (hops.isEmpty()) {
      ReverseGarlic.deliverLocally(
          serverContext, returnPath.ackOhId(), returnPath.ackSessionTag(), payload);
      return;
    }
    if (!ReverseGarlic.tryAcquireReflection()) {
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

  /** The layers of {@link ReverseGarlic#buildOnion}, sealed and framed for protocol 24. */
  private static byte[] buildOnion(ReturnPathV24 returnPath, byte[] payload)
      throws GeneralSecurityException {
    OnionSuite suite = returnPath.suite();
    List<ReturnPath.Hop> hops = returnPath.hops();
    byte[] plaintext =
        ReverseGarlic.deliverTaggedLayer(returnPath.ackOhId(), returnPath.ackSessionTag(), payload);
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
