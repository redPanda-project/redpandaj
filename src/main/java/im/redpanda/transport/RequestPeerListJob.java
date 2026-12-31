package im.redpanda.transport;

import im.redpanda.core.Command;
import im.redpanda.core.ServerContext;
import im.redpanda.crypto.identity.Fingerprint;
import im.redpanda.crypto.identity.OwnIdentity;
import im.redpanda.identity.crypt.SecureRandoms;
import im.redpanda.ops.Job;
import im.redpanda.ops.Log;
import im.redpanda.ops.Settings;
import java.util.Comparator;
import java.util.List;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

public class RequestPeerListJob extends Job {

  private static final Logger logger = LogManager.getLogger();

  /** A near neighbour is one of this many nearest attached nodes. */
  private static final int NEAR = 5;

  /** Protocol 24: whether the next request goes to a near neighbour. */
  private boolean askNear;

  public RequestPeerListJob(ServerContext serverContext) {
    super(serverContext, Settings.readPeerListRequestIntervalMillis(), true);
  }

  @Override
  public void init() {}

  @Override
  public void work() {

    // todo request and send peers over garlic messages...

    try {
      Peer peer =
          serverContext.isProtocol24()
              ? randomAttachedNode()
              : serverContext.getPeerList().getGoodPeer(1.0f);
      if (peer == null) {
        // Empty peer list: nothing to ask this round. This used to NPE straight into the catch
        // below, where it was logged as "Error requesting peerlist" with no exception attached.
        logger.debug("no peer available to request a peer list from");
        return;
      }
      // TD110: enqueueCommand returns false instead of throwing (T115): the peer disconnected
      // since it was picked, or its write buffer is full. Without this branch the request is lost
      // silently and the peer list is not refreshed this round.
      if (!peer.enqueueCommand(Command.REQUEST_PEERLIST)) {
        logger.debug(
            "could not queue REQUEST_PEERLIST for {}: peer disconnected or its write buffer is full",
            peer);
      }
    } catch (Exception e) {
      // Keep the legacy line (log level 100 -> debug) and add the cause, which was dropped.
      Log.put("Error requesting peerlist", 100);
      logger.debug("error requesting peerlist", e);
    }
  }

  /** A node with a protocol-24 link, or null; light clients are never in the peer list. */
  private Peer randomAttachedNode() {
    List<Peer> nodes =
        serverContext.getPeerList().snapshot().stream().filter(Peer::isAttachedNodeV24).toList();
    askNear = !askNear;
    OwnIdentity own = serverContext.getOwnIdentity();
    if (askNear && own != null && own.speaker().isPresent()) {
      // near neighbours know the nodes near to this one
      Fingerprint self = own.speaker().get().fingerprint();
      nodes =
          nodes.stream()
              .sorted(
                  Comparator.comparing(Peer::fingerprintOfNodeV24, AddressBookV24.nearestTo(self)))
              .limit(NEAR)
              .toList();
    }
    return nodes.isEmpty() ? null : nodes.get(SecureRandoms.nextInt(nodes.size()));
  }
}
