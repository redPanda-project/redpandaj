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
 *   <li>a dial to a node with a live link, in either direction, or with another dial under way: the
 *       dialer, before its own flight; the new one closes. So whoever only forwards bytes cannot
 *       displace a link
 *   <li>two accepted: the acceptor; the older one closes
 *   <li>one in each direction: the node with the smaller fingerprint; it keeps the one it has
 *       dialled unless that one is dead. The other node closes nothing
 * </ul>
 *
 * <p>Bookkeeping only, under its own lock: it closes nothing and calls nothing that takes a lock.
 * The caller closes what {@link #establish} returns, outside of this lock.
 */
final class NodeLinksV24 {

  /**
   * A link from which nothing was heard for this long ({@link LinkV24#lastHeardNanos}) is dead for
   * the choice between two links. It does not keep its node from being dialled either: the outbound
   * thread closes a dialled one to a node without a live link and dials again.
   */
  static final long DEAD_AFTER_NANOS = TimeUnit.SECONDS.toNanos(5);

  /** Replacements of a live link within this time count together. */
  private static final long REPLACED_WITHIN_NANOS = TimeUnit.MINUTES.toNanos(1);

  /** The links to one node, and when the last live accepted ones were replaced. */
  private static final class Entry {
    final List<LinkV24> links = new ArrayList<>(2);
    int replacements;
    long beforeLastNanos;
    long lastNanos;

    /** Whether this replacement is the third within {@link #REPLACED_WITHIN_NANOS}. */
    boolean replaced(long now) {
      boolean third = replacements >= 2 && now - beforeLastNanos < REPLACED_WITHIN_NANOS;
      beforeLastNanos = lastNanos;
      lastNanos = now;
      replacements = Math.min(2, replacements + 1);
      return third;
    }
  }

  /**
   * What {@link #establish} has decided.
   *
   * @param losers the links to close
   * @param replacedOften whether a live accepted link of this node has now been replaced for the
   *     third time within a minute, as two running nodes with one identity do
   */
  record Decision(List<LinkV24> losers, boolean replacedOften) {}

  private final Map<Fingerprint, Entry> nodes = new HashMap<>();

  /**
   * Checks and reserves in one step, for a dialled link whose node has just been authenticated.
   *
   * @return false if this node has a live link to that node or another dial to it under way; the
   *     new one is marked as a duplicate then and the caller closes it
   */
  synchronized boolean reserve(LinkV24 link, Fingerprint node, long now) {
    if (isLinked(node, now)) {
      link.markDuplicate();
      return false;
    }
    entry(node).links.add(link);
    return true;
  }

  /**
   * Enters an established link to a node and decides which links to that node are one too many.
   *
   * @param own the fingerprint of this node
   * @return the links to close, possibly {@code link} itself; they are marked as duplicates and no
   *     later decision considers them
   */
  synchronized Decision establish(LinkV24 link, Fingerprint own, Fingerprint node, long now) {
    Entry entry = entry(node);
    List<LinkV24> links = entry.links;
    if (!links.contains(link)) {
      links.add(link);
    }
    if (link.isDuplicate()) {
      return new Decision(List.of(link), false);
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
    boolean replaced =
        !link.isDialer()
            && link == accepted
            && losers.stream().anyMatch(one -> !one.isDialer() && !isDead(one, now));
    return new Decision(losers, replaced && entry.replaced(now));
  }

  /** Takes a link out; does nothing for one that is not in. */
  synchronized void remove(LinkV24 link, Fingerprint node) {
    Entry entry = nodes.get(node);
    if (entry != null && entry.links.remove(link) && entry.links.isEmpty()) {
      nodes.remove(node);
    }
  }

  /** Whether there is a reserved link to this node, or an established one that is not dead. */
  synchronized boolean isLinked(Fingerprint node, long now) {
    return links(node).stream().anyMatch(link -> counts(link) && !isDead(link, now));
  }

  /** Whether there is an established link to this node, other than {@code except}. */
  synchronized boolean isEstablished(Fingerprint node, LinkV24 except) {
    return links(node).stream()
        .anyMatch(link -> link != except && counts(link) && link.isEstablished());
  }

  /** Whether there is an established link to this node that is not dead. */
  synchronized boolean isAlive(Fingerprint node, long now) {
    return links(node).stream()
        .anyMatch(link -> counts(link) && link.isEstablished() && !isDead(link, now));
  }

  /** The number of links in the books. */
  synchronized int size() {
    return nodes.values().stream().mapToInt(entry -> entry.links.size()).sum();
  }

  private Entry entry(Fingerprint node) {
    return nodes.computeIfAbsent(node, key -> new Entry());
  }

  private List<LinkV24> links(Fingerprint node) {
    Entry entry = nodes.get(node);
    return entry == null ? List.of() : entry.links;
  }

  private static boolean counts(LinkV24 link) {
    return !link.isDuplicate() && link.state() != LinkV24.State.CLOSED;
  }

  private static boolean isDead(LinkV24 link, long now) {
    return link.isEstablished() && now - link.lastHeardNanos() >= DEAD_AFTER_NANOS;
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
