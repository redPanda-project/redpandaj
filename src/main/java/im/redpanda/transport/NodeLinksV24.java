package im.redpanda.transport;

import im.redpanda.crypto.identity.Fingerprint;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * The protocol-24 links between this node and other nodes, by authenticated fingerprint, so that
 * two nodes end up with one link. An entry is a dialled link from just before this node shows its
 * identity (reserved), or any established link to a node. Light clients are not listed.
 *
 * <p>One side alone decides which link of a pair goes, so never both:
 *
 * <ul>
 *   <li>two dialled: the dialer, before its own flight; the new one closes unless the old one is
 *       dead
 *   <li>two accepted: the acceptor; the older one closes
 *   <li>one in each direction: the node with the smaller fingerprint; it keeps the one it has
 *       dialled unless that one is dead. The other node closes nothing
 * </ul>
 *
 * <p>Bookkeeping only, under its own lock: it closes nothing and calls nothing that takes a lock.
 * The caller closes what {@link #establish} returns, outside of this lock.
 */
final class NodeLinksV24 {

  /** A link without a PONG for this long is dead for the choice between two links. */
  static final long DEAD_AFTER_NANOS = TimeUnit.SECONDS.toNanos(5);

  private final Map<Fingerprint, List<LinkV24>> nodes = new HashMap<>();

  /**
   * Checks and reserves in one step, for a dialled link whose node has just been authenticated.
   *
   * @return false if this node has a live dialled link to that node already; the new one is marked
   *     as a duplicate then and the caller closes it
   */
  synchronized boolean reserve(LinkV24 link, Fingerprint node, long now) {
    List<LinkV24> links = nodes.computeIfAbsent(node, key -> new ArrayList<>(2));
    for (LinkV24 other : links) {
      if (other.isDialer() && counts(other) && !isDead(other, now)) {
        link.markDuplicate();
        return false;
      }
    }
    links.add(link);
    return true;
  }

  /**
   * Enters an established link to a node and decides which links to that node are one too many.
   *
   * @param own the fingerprint of this node
   * @return the links to close, possibly {@code link} itself; they are marked as duplicates and no
   *     later decision considers them
   */
  synchronized List<LinkV24> establish(LinkV24 link, Fingerprint own, Fingerprint node, long now) {
    List<LinkV24> links = nodes.computeIfAbsent(node, key -> new ArrayList<>(2));
    if (!links.contains(link)) {
      links.add(link);
    }
    if (link.isDuplicate()) {
      return List.of(link);
    }
    List<LinkV24> established =
        links.stream().filter(one -> counts(one) && one.isEstablished()).toList();
    LinkV24 dialled = newest(established, true);
    LinkV24 accepted = newest(established, false);
    List<LinkV24> losers = new ArrayList<>(1);
    for (LinkV24 one : established) {
      if (one != dialled && one != accepted) {
        losers.add(one);
      }
    }
    if (dialled != null
        && accepted != null
        && Arrays.compareUnsigned(own.bytes(), node.bytes()) < 0) {
      losers.add(isDead(dialled, now) ? dialled : accepted);
    }
    losers.forEach(LinkV24::markDuplicate);
    return losers;
  }

  /** Takes a link out; does nothing for one that is not in. */
  synchronized void remove(LinkV24 link, Fingerprint node) {
    List<LinkV24> links = nodes.get(node);
    if (links != null && links.remove(link) && links.isEmpty()) {
      nodes.remove(node);
    }
  }

  /** Whether there is a reserved or established link to this node. */
  synchronized boolean isLinked(Fingerprint node) {
    return nodes.getOrDefault(node, List.of()).stream().anyMatch(NodeLinksV24::counts);
  }

  /** Whether there is an established link to this node, other than {@code except}. */
  synchronized boolean isEstablished(Fingerprint node, LinkV24 except) {
    return nodes.getOrDefault(node, List.of()).stream()
        .anyMatch(link -> link != except && counts(link) && link.isEstablished());
  }

  /** The number of links in the books. */
  synchronized int size() {
    return nodes.values().stream().mapToInt(List::size).sum();
  }

  private static boolean counts(LinkV24 link) {
    return !link.isDuplicate() && link.state() != LinkV24.State.CLOSED;
  }

  private static boolean isDead(LinkV24 link, long now) {
    return link.isEstablished() && now - link.lastPongNanos() >= DEAD_AFTER_NANOS;
  }

  /** The youngest link of one direction, or null. */
  private static LinkV24 newest(List<LinkV24> links, boolean dialled) {
    LinkV24 newest = null;
    for (LinkV24 link : links) {
      if (link.isDialer() == dialled
          && (newest == null || link.createdNanos() - newest.createdNanos() >= 0)) {
        newest = link;
      }
    }
    return newest;
  }
}
