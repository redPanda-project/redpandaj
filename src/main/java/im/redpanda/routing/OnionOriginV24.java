package im.redpanda.routing;

import im.redpanda.crypto.suite.SuiteRegistry;
import im.redpanda.identity.KademliaId;
import im.redpanda.mailbox.OhId;
import im.redpanda.mailbox.ReturnPath;
import im.redpanda.mailbox.ReturnPathV24;
import java.nio.ByteBuffer;
import java.security.GeneralSecurityException;
import java.util.Optional;
import lombok.extern.slf4j.Slf4j;

/**
 * Builds what a sender of protocol 24 needs along hops selected by {@link HopDirectoryV24}: the
 * packet that delivers into a mailbox, for the first hop of the selection, and a return path.
 *
 * <p>A packet method returns empty, so that nothing is sent, if the payload does not fit or a hop
 * key cannot be used.
 */
@Slf4j
public final class OnionOriginV24 {

  private OnionOriginV24() {}

  /** A {@code CMD_DELIVER} packet. */
  public static Optional<byte[]> deliver(
      HopDirectoryV24.Selection path, OhId ohId, byte[] payload) {
    ByteBuffer layer = ByteBuffer.allocate(1 + KademliaId.ID_LENGTH_BYTES + 4 + payload.length);
    layer.put(FlaschenpostV2.CMD_DELIVER);
    ohId.writeTo(layer);
    layer.putInt(payload.length);
    layer.put(payload);
    return packet(path, layer.array());
  }

  /** A {@code CMD_DELIVER_TAGGED} packet; the tag has {@code SESSION_TAG_LEN} bytes. */
  public static Optional<byte[]> deliverTagged(
      HopDirectoryV24.Selection path, OhId ohId, byte[] sessionTag, byte[] payload) {
    requireTag(sessionTag);
    return packet(path, ReverseGarlic.deliverTaggedLayer(ohId, sessionTag, payload));
  }

  /**
   * A {@code CMD_DELIVER_ACKED} packet.
   *
   * @param sessionTag of {@code SESSION_TAG_LEN} bytes, or empty for none
   */
  public static Optional<byte[]> deliverAcked(
      HopDirectoryV24.Selection path,
      OhId ohId,
      byte[] sessionTag,
      ReturnPathV24 returnPath,
      byte[] payload) {
    if (sessionTag.length != 0) {
      requireTag(sessionTag);
    }
    byte[] back = returnPath.serialize();
    ByteBuffer layer =
        ByteBuffer.allocate(
            1
                + KademliaId.ID_LENGTH_BYTES
                + 1
                + sessionTag.length
                + back.length
                + 4
                + payload.length);
    layer.put(FlaschenpostV2.CMD_DELIVER_ACKED);
    ohId.writeTo(layer);
    layer.put((byte) sessionTag.length);
    layer.put(sessionTag);
    layer.put(back);
    layer.putInt(payload.length);
    layer.put(payload);
    return packet(path, layer.array());
  }

  /**
   * A return path over the selected hops. It lives as long as the registry allows from now, but not
   * longer than that from the earliest {@code not_after} of the hops' bundles: a hop keeps a key no
   * longer.
   *
   * @return empty for more than {@link ReturnPath#MAX_HOPS} hops
   */
  public static Optional<ReturnPathV24> returnPath(
      SuiteRegistry suites, HopDirectoryV24.Selection path, OhId ackOhId, byte[] ackSessionTag) {
    if (path.hops().size() > ReturnPath.MAX_HOPS) {
      return Optional.empty();
    }
    long expiresAt =
        Math.min(System.currentTimeMillis() / 1000, path.earliestNotAfter())
            + suites.maxReturnPathLifetimeSeconds();
    return Optional.of(
        new ReturnPathV24(path.suite(), expiresAt, ackOhId, ackSessionTag, path.hops()));
  }

  private static void requireTag(byte[] sessionTag) {
    if (sessionTag.length != FlaschenpostV2.SESSION_TAG_LEN) {
      throw new IllegalArgumentException("invalid session tag length: " + sessionTag.length);
    }
  }

  private static Optional<byte[]> packet(HopDirectoryV24.Selection path, byte[] innermost) {
    try {
      return Optional.of(ReverseGarlicV24.wrap(path.suite(), path.hops(), innermost));
    } catch (GeneralSecurityException | IllegalArgumentException e) {
      log.debug("failed to build an onion packet: {}", e.getMessage());
      return Optional.empty();
    }
  }
}
