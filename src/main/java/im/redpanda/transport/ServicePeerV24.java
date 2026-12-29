package im.redpanda.transport;

import im.redpanda.core.Command;
import im.redpanda.crypto.identity.Fingerprint;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.NodeId;
import im.redpanda.ops.SourceRateLimiter;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * The {@link Peer} the services see for the other side of protocol-24 links: it stands for a node
 * or a light client, not for an address, and hands every frame to the link it carries. It has no
 * address to dial (port 0) and no keys; a node's {@link KademliaId} is the start of its
 * fingerprint.
 *
 * <p>Which link it carries is set by {@link ServicePeersV24}; without one it is not connected.
 */
final class ServicePeerV24 extends Peer {

  private static final byte[] NO_BODY = new byte[0];

  /** A passed-on frame is queued only while, with it, no more than this waits on the link. */
  private static final int FORWARD_BACKLOG_BYTES = 128 * 1024;

  /** Null for a light client. */
  private final Fingerprint fingerprint;

  private final Consumer<String> closer;

  private volatile LinkV24 link;

  /**
   * Makes the look at what waits and the queueing one step, for {@link #tryEnqueueFrame} and {@link
   * #enqueueForwarded}.
   */
  private final Object bulkLock = new Object();

  /**
   * @param fingerprint of the node, or null for a light client
   * @param closer what {@link #disconnect} does
   */
  ServicePeerV24(String ip, Fingerprint fingerprint, Consumer<String> closer) {
    super(ip, 0, fingerprint == null ? null : new NodeId(KademliaId.fromFingerprint(fingerprint)));
    this.fingerprint = fingerprint;
    this.closer = closer;
    setLightClient(fingerprint == null);
    connectedSince = System.currentTimeMillis();
    setLastPongReceived(connectedSince);
  }

  /** Sends over this link from now on; null for none. */
  void carry(LinkV24 next) {
    link = next;
    setConnected(next != null);
  }

  LinkV24 carried() {
    return link;
  }

  @Override
  public Fingerprint fingerprintOfNodeV24() {
    return fingerprint;
  }

  private boolean send(byte command, byte[] body) {
    LinkV24 current = link;
    return current != null && current.send(command, body);
  }

  @Override
  public boolean enqueueCommand(byte command) {
    return send(command, NO_BODY);
  }

  @Override
  public boolean enqueueFrame(byte command, byte[] payload) {
    return send(command, payload);
  }

  /** A link is never exchanged for another one, only taken away. */
  @Override
  public boolean enqueueFrameOn(SocketChannel connection, byte command, byte[] payload) {
    return getSocketChannel() == connection && send(command, payload);
  }

  @Override
  public void disconnectConnection(SocketChannel connection, String reason) {
    if (getSocketChannel() == connection) {
      disconnect(reason);
    }
  }

  @Override
  public void closeAfterFailedCommand(SocketChannel connection) {
    disconnectConnection(connection, "command failed");
  }

  /**
   * For the Kademlia jobs, which queue many frames at once and try again: nothing is queued while
   * much waits already, so that they do not fill the queue of the link, which would close it. A
   * {@code KADEMLIA_GET} is too small for that and is always queued: a search has only a few
   * seconds. Queueing never waits, so the timeout plays no part.
   */
  @Override
  public boolean tryEnqueueFrame(byte command, byte[] payload, long timeout, TimeUnit unit) {
    synchronized (bulkLock) {
      LinkV24 current = link;
      return current != null
          && (command == Command.KADEMLIA_GET || current.backlog() <= LinkV24.BACKPRESSURE_BYTES)
          && current.send(command, payload);
    }
  }

  @Override
  public boolean enqueueForwarded(byte command, byte[] payload) {
    synchronized (bulkLock) {
      LinkV24 current = link;
      return current != null
          && current.backlog() + payload.length <= FORWARD_BACKLOG_BYTES
          && current.send(command, payload);
    }
  }

  /** Protocol 24 has no command of this shape. */
  @Override
  public boolean enqueueTimestamp(byte command, long timestamp) {
    return false;
  }

  /** Protocol 24 takes type and body, not built frames. */
  @Override
  public boolean enqueueGrowingFrame(ByteBuffer frame) {
    return false;
  }

  @Override
  public boolean hasQueuedOutboundBytes() {
    LinkV24 current = link;
    return current != null && current.backlog() > 0;
  }

  @Override
  public SourceRateLimiter.Source sourceV24() {
    LinkV24 current = link;
    return current == null
        ? null
        : SourceRateLimiter.sourceOf(current.channel().socket().getInetAddress());
  }

  @Override
  public int backlogBytesV24() {
    LinkV24 current = link;
    return current == null ? 0 : current.backlog();
  }

  @Override
  public SocketChannel getSocketChannel() {
    LinkV24 current = link;
    return current == null ? null : current.channel();
  }

  @Override
  public void disconnect(String reason) {
    closer.accept(reason);
  }

  @Override
  public boolean fitsFrame(byte command, int bodyLength) {
    LinkV24 current = link;
    return current == null || current.fits(command, bodyLength);
  }

  /** The links ping on their own. */
  @Override
  public void sendPing() {
    // nothing to do
  }
}
