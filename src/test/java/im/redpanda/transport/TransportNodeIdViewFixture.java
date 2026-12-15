package im.redpanda.transport;

import im.redpanda.identity.NodeId;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest}: a {@code transport} class that
 * calls the deprecated BouncyCastle views of {@link NodeId} without touching a BouncyCastle type
 * itself, so only the method part of the rule can catch it. Test source only.
 */
public final class TransportNodeIdViewFixture {

  private TransportNodeIdViewFixture() {}

  @SuppressWarnings("deprecation")
  public static Object publicView(NodeId nodeId) {
    return nodeId.getEncryptionPubKey();
  }

  @SuppressWarnings("deprecation")
  public static Object privateView(NodeId nodeId) {
    return nodeId.getEncryptionKey();
  }
}
