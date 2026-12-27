package im.redpanda.transport;

import im.redpanda.core.ServerContext;
import im.redpanda.crypto.identity.Fingerprint;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * The {@link ServicePeerV24}s of the attached protocol-24 links.
 *
 * <p>A node has one peer for all its links, which is in the {@link PeerList} while there is a link.
 * It carries the link attached last, which takes what the node starts itself, and falls back to the
 * one before when that closes. Each link has a second peer of its own for answers, so that they go
 * out where the request came in. A light client has one peer per link, never in the peer list.
 *
 * <p><b>Gaps.</b> A link is attached with the first traffic frame of the other side, but the links
 * it replaces are closed when it is established: in between, the peer of the node stays in the list
 * while it is not connected. A frame sent then, or between the closing of the carrying link and its
 * detachment, is dropped, also if another link to the node is alive.
 *
 * <p><b>Lock order.</b> {@code Peer.writeBufferLock} before the lock of this object before the
 * locks of {@link PeerList} and {@link NodeLinksV24}. Under the lock of this object nothing else is
 * taken, in particular no {@code writeBufferLock}.
 */
final class ServicePeersV24 {

  private static final Logger logger = LogManager.getLogger();

  /** The peer of one node and its attached links, the carrying one last. */
  private static final class Entry {
    final ServicePeerV24 peer;
    final List<LinkV24> links = new ArrayList<>(2);

    Entry(ServicePeerV24 peer) {
      this.peer = peer;
    }
  }

  private final ServerContext serverContext;
  private final LinksV24 links;
  private final Map<Fingerprint, Entry> nodes = new HashMap<>();

  ServicePeersV24(ServerContext serverContext, LinksV24 links) {
    this.serverContext = serverContext;
    this.links = links;
  }

  /** Gives an established link its peers; nothing for a closed link or one that is one too many. */
  synchronized void attach(LinkV24 link) {
    // close() sets the state before it detaches: a link seen open here is detached afterwards
    if (link.state() != LinkV24.State.ESTABLISHED || link.isDuplicate()) {
      return;
    }
    ServicePeerV24 answer = new ServicePeerV24(link.ip(), link.node(), link::close);
    answer.carry(link);
    if (link.node() == null) {
      link.attached(answer, answer);
      return;
    }
    Entry entry = nodes.get(link.node());
    if (entry == null) {
      Fingerprint node = link.node();
      entry =
          new Entry(
              new ServicePeerV24(link.ip(), node, reason -> links.closeLinksTo(node, reason)));
      // connected before anyone can find it in the list
      entry.peer.carry(link);
      nodes.put(node, entry);
      if (serverContext.getPeerList().add(entry.peer) != null) {
        logger.warn("the peer list has another peer with the id of the node {}", node);
      }
    } else {
      entry.peer.ip = link.ip();
      entry.peer.carry(link);
    }
    entry.links.add(link);
    link.attached(entry.peer, answer);
  }

  /**
   * Takes a closed link out. A node's peer leaves the peer list with its last link, but stays while
   * another established link to the node is still to be attached.
   */
  synchronized void detach(LinkV24 link) {
    ServicePeerV24 answer = link.answerPeer();
    if (answer != null) {
      answer.carry(null);
    }
    Entry entry = link.node() == null ? null : nodes.get(link.node());
    if (entry == null) {
      return;
    }
    entry.links.remove(link);
    if (!entry.links.isEmpty()) {
      entry.peer.carry(entry.links.getLast());
      return;
    }
    entry.peer.carry(null);
    // a successor that closes after this check is detached after this call
    if (!links.isEstablishedTo(link.node(), link)) {
      nodes.remove(link.node());
      serverContext.getPeerList().removeExact(entry.peer);
    }
  }

  /** The peer of a node with a link. */
  synchronized Optional<Peer> node(Fingerprint node) {
    return Optional.ofNullable(nodes.get(node)).map(entry -> entry.peer);
  }
}
