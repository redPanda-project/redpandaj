package im.redpanda.transport;

import im.redpanda.crypto.identity.Fingerprint;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.crypt.SecureRandoms;
import im.redpanda.routing.way.NeighborChoice;
import im.redpanda.routing.way.NeighborChoice.Candidate;
import im.redpanda.routing.way.NeighborChoice.Place;
import im.redpanda.routing.way.TrustBook;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Which nodes a node on protocol 24 wants to be linked to, by the rules of {@link NeighborChoice}
 * and with what it has seen of them itself ({@link TrustBook}).
 *
 * <p>Only nodes that were found at an address or are linked decide what is wanted: which links
 * stay, and which give way. A second choice, which also takes the nodes that an address is only
 * said to be of, adds addresses to dial and nothing else. An address whose dials have used up their
 * retries does not count.
 */
final class NeighborsV24 {

  /** How long a node has to be unwanted before the own link to it is closed. */
  static final Duration CLOSE_AFTER = Duration.ofMinutes(10);

  private static final long TICK_NANOS = Duration.ofHours(1).toNanos();

  /** With fewer own links than this, the addresses where no node was found are all dialled. */
  static final int FEW_OWN_LINKS = 8;

  /** With more links than that, one of those addresses is dialled in this time. */
  private static final long FURTHER_NANOS = Duration.ofMinutes(1).toNanos();

  /**
   * The last choice.
   *
   * @param wanted of the found and linked nodes
   * @param held those of them that hold a place for proven nodes
   * @param found the found and linked nodes
   * @param toReach the ids of the nodes whose addresses are dialled: wanted ones and those the
   *     second choice adds
   * @param unreached those that could not be dialled
   */
  private record Choice(
      Fingerprint own,
      Set<Fingerprint> wanted,
      Set<KademliaId> held,
      Set<Fingerprint> found,
      Set<KademliaId> toReach,
      Set<Fingerprint> unreached,
      int linked) {}

  /** What is known of one node. */
  private static final class Known {
    String ip;
    boolean connected;
  }

  private final LongSupplier nanoClock;
  private final LongSupplier hours;
  private final long seed;

  /** Guarded by this. */
  private final TrustBook book = new TrustBook();

  /** Null before the first choice. */
  private volatile Choice choice;

  /** Since when a node with an own link has been unwanted; guarded by this. */
  private final Map<Fingerprint, Long> unwantedSince = new HashMap<>();

  /** Guarded by this. */
  private Long tickedNanos;

  /** When an address was last dialled for want of anything else; guarded by this. */
  private Long furtherNanos;

  /**
   * @param nanoClock for intervals
   * @param hours the hour of the day count, for the records of other nodes
   * @param seed of the choice among equal nodes, which so stays the same from round to round
   */
  NeighborsV24(LongSupplier nanoClock, LongSupplier hours, long seed) {
    this.nanoClock = nanoClock;
    this.hours = hours;
    this.seed = seed;
  }

  /** The node found at an address by a handshake, here or in the last run; null if none was. */
  static Fingerprint foundAt(Peer peer) {
    Fingerprint found = peer.fingerprintV24;
    return found != null ? found : peer.savedFingerprintV24;
  }

  /** The node an address is taken to be of, proven or not. */
  private static Fingerprint saidAt(Peer peer) {
    Fingerprint found = foundAt(peer);
    if (found != null) {
      return found;
    }
    Fingerprint claimed = peer.claimedFingerprintV24;
    return claimed != null ? claimed : peer.hintedFingerprintV24;
  }

  /**
   * Chooses anew and returns the addresses to dial, in this order: those of nodes to reach, of the
   * nodes without a link first and the nearest first; then addresses where no node was found yet,
   * all of them while there are few links; then, one a minute, an address of a found node that is
   * not to be reached and has no link (with many links one of these and those before together);
   * then those whose retries are used up, which the caller drops or still tries. The caller passes
   * over an address whose node was found there lately and has a link.
   *
   * @param linked the nodes with a live link, with the ip of that link
   * @param own the number of links this node has dialled itself
   */
  synchronized List<Peer> choose(
      Fingerprint self, List<Peer> peers, Map<Fingerprint, String> linked, int own) {
    Map<Fingerprint, Known> found = new LinkedHashMap<>();
    Map<Fingerprint, Known> said = new LinkedHashMap<>();
    Set<Fingerprint> failed = new HashSet<>();
    Set<Fingerprint> givenUp = new HashSet<>();
    List<Peer> addresses = peers.stream().filter(Peer::isDialable).toList();
    for (Peer peer : addresses) {
      Fingerprint there = foundAt(peer);
      if (there != null && peer.retries > 0) {
        failed.add(there);
      }
      Fingerprint node = saidAt(peer);
      if (node == null || node.equals(self)) {
        continue;
      }
      if (OutboundHandler.hasUsedUpRetries(peer)) {
        if (there != null) {
          givenUp.add(node);
        }
        continue;
      }
      Known known = (there != null ? found : said).computeIfAbsent(node, key -> new Known());
      known.ip = peer.ip;
      known.connected |= peer.isConnecting || peer.linkV24 != null;
    }
    linked.forEach(
        (node, ip) -> {
          Known known = found.computeIfAbsent(node, key -> new Known());
          known.ip = ip;
          known.connected = true;
        });
    // found ones first: of two nodes with one id the choice takes the first
    Map<Fingerprint, Known> named = new LinkedHashMap<>(found);
    said.forEach(named::putIfAbsent);

    Choice last = choice;
    Set<KademliaId> heldBefore = last == null ? Set.of() : last.held();
    Map<Fingerprint, Place> places = places(self, found, heldBefore);
    Set<Fingerprint> wanted = places.keySet();
    Set<KademliaId> held =
        places.entrySet().stream()
            .filter(e -> e.getValue() == Place.NEAR_PROVEN || e.getValue() == Place.KEPT)
            .map(e -> KademliaId.fromFingerprint(e.getKey()))
            .collect(Collectors.toSet());
    // in a small mesh all are dialled
    Set<KademliaId> toReach =
        Stream.concat(
                wanted.stream(),
                (found.size() <= NeighborChoice.SMALL_NET ? named : places(self, named, heldBefore))
                    .keySet().stream())
            .map(KademliaId::fromFingerprint)
            .collect(Collectors.toSet());
    Set<Fingerprint> unreached = new HashSet<>(failed);
    unreached.removeIf(
        node -> linked.containsKey(node) || !(wanted.contains(node) || givenUp.contains(node)));
    choice = new Choice(self, wanted, held, found.keySet(), toReach, unreached, linked.size());

    // read once: retries and nodes change under other threads, which a sort does not stand
    record Dial(Peer peer, int retries, Fingerprint node, boolean linked) {}
    Comparator<Dial> order =
        Comparator.comparing(Dial::linked)
            .thenComparingInt(Dial::retries)
            .thenComparing(Dial::node, Comparator.nullsLast(AddressBookV24.nearestTo(self)));
    List<Dial> first = new ArrayList<>();
    List<Dial> further = new ArrayList<>();
    List<Dial> others = new ArrayList<>();
    List<Dial> usedUp = new ArrayList<>();
    for (Peer peer : addresses) {
      Fingerprint node = saidAt(peer);
      Dial dial = new Dial(peer, peer.retries, node, node != null && linked.containsKey(node));
      if (OutboundHandler.hasUsedUpRetries(peer)) {
        usedUp.add(dial);
      } else if (node != null && toReach.contains(KademliaId.fromFingerprint(node))) {
        first.add(dial);
      } else if (foundAt(peer) == null) {
        further.add(dial);
      } else if (!dial.linked()) {
        others.add(dial);
      }
    }
    first.sort(order);
    further.sort(order);
    if (linked.size() >= NeighborChoice.SMALL_NET && own >= FEW_OWN_LINKS) {
      others.addAll(further);
      further.clear();
    }
    return Stream.of(first, further, oneInAWhile(others), usedUp)
        .flatMap(List::stream)
        .map(Dial::peer)
        .toList();
  }

  /** One of them at random if the last one is long enough ago, else none. */
  private <T> List<T> oneInAWhile(List<T> addresses) {
    long now = nanoClock.getAsLong();
    if (addresses.isEmpty() || (furtherNanos != null && now - furtherNanos < FURTHER_NANOS)) {
      return List.of();
    }
    furtherNanos = now;
    return List.of(addresses.get(SecureRandoms.nextInt(addresses.size())));
  }

  /** The choice of the rules among these nodes. */
  private Map<Fingerprint, Place> places(
      Fingerprint self, Map<Fingerprint, Known> nodes, Set<KademliaId> held) {
    long hour = hours.getAsLong();
    Map<KademliaId, Fingerprint> byId = new HashMap<>();
    List<Candidate> candidates = new ArrayList<>();
    nodes.forEach(
        (node, known) -> {
          KademliaId id = KademliaId.fromFingerprint(node);
          // one node per id, the first
          if (byId.putIfAbsent(id, node) != null) {
            return;
          }
          long first = book.firstSeen(id);
          candidates.add(
              new Candidate(
                  id,
                  book.proven(id, hour),
                  book.reliable(id),
                  book.recorded(id),
                  first == Long.MAX_VALUE ? first : first / 24,
                  rangeOf(known.ip),
                  known.connected));
        });
    Map<Fingerprint, Place> places = new HashMap<>();
    NeighborChoice.choose(KademliaId.fromFingerprint(self), candidates, held, seed)
        .forEach((id, place) -> places.put(byId.get(id), place));
    return places;
  }

  /**
   * The node whose link this node has dialled and should close now, if any; none while there are no
   * more links than a small mesh has.
   *
   * @param dialled the nodes with an own established link
   */
  synchronized Optional<Fingerprint> toClose(Set<Fingerprint> dialled) {
    Choice last = choice;
    if (last == null || last.linked() <= NeighborChoice.SMALL_NET) {
      unwantedSince.clear();
      return Optional.empty();
    }
    unwantedSince.keySet().removeIf(node -> !dialled.contains(node) || wanted(node));
    long now = nanoClock.getAsLong();
    Fingerprint close = null;
    for (Fingerprint node : dialled) {
      if (!wanted(node)
          && now - unwantedSince.computeIfAbsent(node, key -> now) >= CLOSE_AFTER.toNanos()) {
        close = node;
      }
    }
    unwantedSince.remove(close);
    return Optional.ofNullable(close);
  }

  boolean wanted(Fingerprint node) {
    Choice last = choice;
    return last != null && last.wanted().contains(node);
  }

  synchronized boolean proven(Fingerprint node) {
    return book.proven(KademliaId.fromFingerprint(node), hours.getAsLong());
  }

  /** Whether the last choice has seen this node found or linked and neither wants nor proves it. */
  boolean expendable(Fingerprint node) {
    Choice last = choice;
    return last != null && last.found().contains(node) && !wanted(node) && !proven(node);
  }

  /** The farthest from this node first, unknown ones last; before a choice all are equal. */
  Comparator<Fingerprint> farthestFirst() {
    Choice last = choice;
    return last == null
        ? (one, other) -> 0
        : Comparator.nullsLast(AddressBookV24.nearestTo(last.own()).reversed());
  }

  /**
   * Books the hours in the records; called often, it does something once an hour.
   *
   * @param linked the nodes with a live link
   */
  synchronized void tick(Supplier<Set<Fingerprint>> linked) {
    long now = nanoClock.getAsLong();
    if (tickedNanos != null && now - tickedNanos < TICK_NANOS) {
      return;
    }
    tickedNanos = now;
    Choice last = choice;
    book.hourTick(
        hours.getAsLong(), ids(linked.get()), ids(last == null ? Set.of() : last.unreached()));
  }

  private static Set<KademliaId> ids(Set<Fingerprint> nodes) {
    return nodes.stream().map(KademliaId::fromFingerprint).collect(Collectors.toSet());
  }

  /** The /24 of an IPv4 address or the /48 of an IPv6 one, as a number; 0 if unknown. */
  private static int rangeOf(String ip) {
    Optional<InetAddress> address = AddressBookV24.parse(ip);
    if (address.isEmpty()) {
      return 0;
    }
    int length = address.get() instanceof Inet6Address ? 6 : 3;
    return ByteBuffer.wrap(address.get().getAddress(), 0, length).hashCode();
  }
}
