package im.redpanda.transport;

import im.redpanda.core.ServerContext;
import im.redpanda.crypto.identity.Fingerprint;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.crypt.SecureRandoms;
import im.redpanda.identity.crypt.Utils;
import im.redpanda.ops.Settings;
import im.redpanda.ops.SourceRateLimiter;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Predicate;
import java.util.stream.Stream;

/**
 * The rules for the dialable addresses of a node on protocol 24, which live in its {@link
 * PeerList}.
 *
 * <ul>
 *   <li>An address is brought into the form of {@link InetAddress} once and checked, compared and
 *       stored in that form. Only IP literals are read, so nothing is looked up.
 *   <li>An address comes from the configuration, from a node that has connected ({@code inbound}),
 *       from a peer list ({@code named}) or from the peers file ({@code restored}). Only addresses
 *       that have answered once are passed on: reached by a handshake of this node, or claimed by
 *       an inbound node and connected to by the {@link DialBackV24}.
 *   <li>A node met on an inbound link that names port 0, or does not answer where it claims to
 *       listen, can be passed on without an address ({@code nameless}). There are at most {@link
 *       #NAMELESS_PER_SOURCE} of them per source of that link and {@link #NAMELESS_MAX} in all.
 *       When there are too many, one gives way: in all, of the IPv4 address or IPv6 /48 that has
 *       the most; there, as among those of one source, one without a link first, then the oldest.
 *   <li>A source is an IPv4 address or an IPv6 /64.
 *   <li>A merely named address is one that was read from a list and never reached. There are at
 *       most {@link #NAMED_PER_SENDER} of them per sender and {@link #NAMED_PER_SOURCE} per source.
 *   <li>A claimed address is one an inbound node has named as its own and that was never reached.
 *       There are at most {@link #CLAIMS_PER_SOURCE} of them per source; the oldest one whose node
 *       has no link gives way to a new one.
 *   <li>Service peers do not count towards the size of the list. In a full one gives way, in this
 *       order: an address whose dials have failed; a merely named one of the sender that has the
 *       most of them, if the new one comes from a sender with fewer, the one of the farthest node
 *       first ({@link NeighborsV24}); the oldest claimed one whose node has no link; for an inbound
 *       node also the oldest claimed one with a link; one reached of the source that has the most
 *       of them, if it has more than {@link #REACHED_KEPT_PER_SOURCE}; last the found one of the
 *       farthest node that has no link and is neither wanted nor proven, for a merely named new one
 *       only while less than a quarter of the list is merely named.
 *   <li>An authenticated node at an address counts more than a claim: a claim of another node
 *       removes the fingerprint only once the authentication is no longer current.
 *   <li>Addresses are passed on in random order, those reached or with a link first; to a node half
 *       of them are those nearest to it.
 *   <li>An address that has turned out to be the node's own is not taken again for a day.
 * </ul>
 */
final class AddressBookV24 {

  /** An IPv6 literal with an embedded IPv4 address is this long at most. */
  static final int MAX_IP_LENGTH = 45;

  static final int NAMED_PER_SENDER = 20;

  static final int NAMED_PER_SOURCE = 4;

  static final int CLAIMS_PER_SOURCE = 4;

  /** A full list takes no reached address from a source that has this many or fewer. */
  static final int REACHED_KEPT_PER_SOURCE = 4;

  /** How long an address that has led back to this node is left alone. */
  static final Duration OWN_FOR = Duration.ofDays(1);

  private static final int OWN_REMEMBERED = 64;

  static final int NAMELESS_PER_SOURCE = 4;

  static final int NAMELESS_MAX = 256;

  /** An address to pass on, with the node found or claimed there, or null. */
  record Address(String ip, int port, Fingerprint node) {}

  private final ServerContext serverContext;
  private final LongSupplier nanoClock;

  /** Whether there is a link to a node. */
  private final Predicate<Fingerprint> linked;

  /**
   * Addresses that have led back to this node, with the time of that, the oldest first out; guarded
   * by this.
   */
  private final Map<String, Long> own = new LinkedHashMap<>();

  /** The nodes without an address, with the source each was met on; guarded by this. */
  private final Map<Fingerprint, InetAddress> nameless = new LinkedHashMap<>();

  private final NeighborsV24 neighbors;

  /** The running number of the last claim; guarded by this. */
  private long claims;

  AddressBookV24(
      ServerContext serverContext,
      LongSupplier nanoClock,
      Predicate<Fingerprint> linked,
      NeighborsV24 neighbors) {
    this.serverContext = serverContext;
    this.nanoClock = nanoClock;
    this.linked = linked;
    this.neighbors = neighbors;
  }

  /** The address of an IP literal; empty for anything else, without a name lookup. */
  static Optional<InetAddress> parse(String ip) {
    if (ip == null || ip.length() > MAX_IP_LENGTH || !Utils.isIpLiteral(ip)) {
      return Optional.empty();
    }
    String host = ip.startsWith("[") && ip.endsWith("]") ? ip.substring(1, ip.length() - 1) : ip;
    try {
      // in brackets a string is read as an IPv6 literal or not at all
      return Optional.of(InetAddress.getByName(host.indexOf(':') >= 0 ? "[" + host + "]" : host));
    } catch (UnknownHostException e) {
      return Optional.empty();
    }
  }

  /** The form an address is stored in; anything that is no IP literal comes back as it is. */
  static String normalize(String ip) {
    return parse(ip).map(InetAddress::getHostAddress).orElse(ip);
  }

  /** What limits per source count by: an IPv4 address itself, of an IPv6 address its /64. */
  static InetAddress sourceOf(InetAddress address) {
    if (!(address instanceof Inet6Address)) {
      return address;
    }
    byte[] bytes = address.getAddress();
    Arrays.fill(bytes, 8, bytes.length, (byte) 0);
    try {
      return InetAddress.getByAddress(bytes);
    } catch (UnknownHostException e) {
      throw new IllegalStateException("16 bytes are an address", e);
    }
  }

  private static boolean isLocal(InetAddress address) {
    return address.isLoopbackAddress()
        || address.isSiteLocalAddress()
        || address.isLinkLocalAddress()
        // carrier-grade NAT and IPv6 unique local, which InetAddress has no question for
        || Utils.isLocalAddress(address.getHostAddress());
  }

  /** Whether the address may be passed between this node and the one at {@code other}. */
  private static boolean isPlausible(InetAddress address, int port, String other) {
    return port >= 1
        && port <= 65535
        && !address.isAnyLocalAddress()
        && !address.isMulticastAddress()
        && (!isLocal(address) || parse(other).filter(AddressBookV24::isLocal).isPresent());
  }

  /**
   * An address a node has named in a list: the entry of the peer list for it, added if it is new;
   * empty if it is not one to dial or there is no room.
   */
  synchronized Optional<Peer> named(Fingerprint sender, String senderIp, String ip, int port) {
    // a zone index says something on the machine of the sender only
    Optional<InetAddress> address = ip.indexOf('%') >= 0 ? Optional.empty() : parse(ip);
    if (address.isEmpty() || !isDialable(address.get(), port, senderIp)) {
      return Optional.empty();
    }
    String normalized = address.get().getHostAddress();
    PeerList peerList = serverContext.getPeerList();
    Peer known = peerList.getByAddress(normalized, port);
    if (known != null) {
      return Optional.of(known);
    }
    InetAddress source = sourceOf(address.get());
    int ofSender = 0;
    int atSource = 0;
    for (Peer peer : peerList.snapshot()) {
      if (isMerelyNamed(peer)) {
        ofSender += sender.equals(peer.namedByV24) ? 1 : 0;
        atSource += isAt(peer, source) ? 1 : 0;
      }
    }
    if (ofSender >= NAMED_PER_SENDER || atSource >= NAMED_PER_SOURCE) {
      return Optional.empty();
    }
    Peer peer = new Peer(normalized, port);
    peer.namedByV24 = sender;
    return add(peerList, peer, ofSender, false);
  }

  /**
   * An address of the peers file, to be dialled; {@code node} is what the file says was there,
   * which the next handshake has to show.
   *
   * @return false if it is not one to dial or there is no room
   */
  synchronized boolean restored(String ip, int port, Fingerprint node) {
    Optional<InetAddress> address = ip.indexOf('%') >= 0 ? Optional.empty() : parse(ip);
    if (address.isEmpty() || !isDialable(address.get(), port, ip)) {
      return false;
    }
    String normalized = address.get().getHostAddress();
    PeerList peerList = serverContext.getPeerList();
    Peer known = peerList.getByAddress(normalized, port);
    if (known != null) {
      if (known.fingerprintV24 == null) {
        known.restoredV24(node, nanoClock.getAsLong());
      }
      return true;
    }
    Peer peer = new Peer(normalized, port);
    peer.restoredV24(node, nanoClock.getAsLong());
    return add(peerList, peer, 0, false).isPresent();
  }

  /**
   * A node has connected: the ip it came from and the port it says it listens on. One claimed
   * address that was never reached is kept per node.
   *
   * @return the entry of that address if it has yet to answer
   */
  synchronized Optional<Peer> inbound(Fingerprint node, String ip, int port) {
    Optional<InetAddress> address = parse(ip);
    if (address.isEmpty() || !isDialable(address.get(), port, ip)) {
      return Optional.empty();
    }
    String normalized = address.get().getHostAddress();
    PeerList peerList = serverContext.getPeerList();
    Peer known = peerList.getByAddress(normalized, port);
    if (known != null) {
      return claimKnown(peerList, known, node, address.get())
          ? Optional.of(known).filter(peer -> !peer.answeredV24)
          : Optional.empty();
    }
    for (Peer peer : peerList.snapshot()) {
      if (isClaim(peer) && node.equals(peer.claimedFingerprintV24)) {
        release(peerList, peer);
      }
    }
    if (!makeRoomAtSource(peerList, sourceOf(address.get()))) {
      return Optional.empty();
    }
    Peer peer = new Peer(normalized, port);
    peer.claimedFingerprintV24 = node;
    peer.claimOrderV24 = ++claims;
    return add(peerList, peer, 0, true);
  }

  /**
   * The claimant of an address leaves it: one that has answered stays, without a claimant, the
   * others are dropped.
   */
  private static void release(PeerList peerList, Peer peer) {
    if (peer.answeredV24) {
      peer.claimedFingerprintV24 = null;
    } else {
      drop(peerList, peer);
    }
  }

  /** The address an inbound node claims has connected. */
  synchronized void answered(Fingerprint node, String ip, int port) {
    inbound(node, ip, port).ifPresent(peer -> peer.answeredV24 = true);
    nameless.remove(node);
  }

  /**
   * A node that says that it listens nowhere: the addresses it was reached at and those it merely
   * claims are dropped. On the address of another node, and on one that has answered, its claim is
   * taken back and the entry stays.
   */
  synchronized void listensNowhere(Fingerprint node, InetAddress source) {
    PeerList peerList = serverContext.getPeerList();
    for (Peer peer : peerList.snapshot()) {
      if (peer instanceof ServicePeerV24) {
        continue;
      }
      // whose address this is: of the node reached there, else of the one that claims it
      Fingerprint holder =
          peer.fingerprintV24 != null ? peer.fingerprintV24 : peer.savedFingerprintV24;
      if (node.equals(holder)) {
        drop(peerList, peer);
      } else if (node.equals(peer.claimedFingerprintV24)) {
        if (holder == null) {
          release(peerList, peer);
        } else {
          peer.claimedFingerprintV24 = null;
        }
      }
    }
    unanswered(node, source);
  }

  /** A node met on a link from {@code source} has no address that answers. */
  synchronized void unanswered(Fingerprint node, InetAddress source) {
    InetAddress at = sourceOf(source);
    // removed first, so that it becomes the youngest
    nameless.remove(node);
    List<Fingerprint> there =
        nameless.entrySet().stream()
            .filter(entry -> entry.getValue().equals(at))
            .map(Map.Entry::getKey)
            .toList();
    nameless.put(node, at);
    if (there.size() >= NAMELESS_PER_SOURCE) {
      Stream.concat(there.stream(), Stream.of(node))
          .min(Comparator.comparing(linked::test))
          .ifPresent(nameless::remove);
    }
    if (nameless.size() > NAMELESS_MAX) {
      Map<String, Integer> perAggregate = new HashMap<>();
      nameless
          .values()
          .forEach(one -> perAggregate.merge(SourceRateLimiter.aggregateOf(one), 1, Integer::sum));
      Comparator<Fingerprint> largestFirst =
          Comparator.comparingInt(
              one -> -perAggregate.get(SourceRateLimiter.aggregateOf(nameless.get(one))));
      nameless.keySet().stream()
          .min(largestFirst.thenComparing(linked::test))
          .ifPresent(nameless::remove);
    }
  }

  /** The nodes to pass on without an address: those of which no address is known here. */
  synchronized List<Fingerprint> nameless() {
    Set<Fingerprint> dialable = new HashSet<>();
    for (Peer peer : serverContext.getPeerList().snapshot()) {
      if (peer instanceof ServicePeerV24) {
        continue;
      }
      dialable.add(peer.fingerprintV24);
      if (peer.answeredV24) {
        dialable.add(peer.claimedFingerprintV24);
      }
    }
    return nameless.keySet().stream().filter(node -> !dialable.contains(node)).toList();
  }

  /** A node claims an address that is in the list already; false if that is not taken. */
  private boolean claimKnown(PeerList peerList, Peer known, Fingerprint node, InetAddress address) {
    boolean claim = known.claimOrderV24 > 0 || known.namedByV24 != null;
    boolean forgets =
        known.nodeAtAddressV24(nanoClock.getAsLong()) == null && !node.equals(known.fingerprintV24);
    // one that only now counts as claimed, named or reached until here, needs room at its source
    if (claim
        && !isClaim(known)
        && (known.fingerprintV24 == null || forgets)
        && !makeRoomAtSource(peerList, sourceOf(address))) {
      return false;
    }
    if (forgets) {
      known.fingerprintV24 = null;
    }
    known.claimedFingerprintV24 = node;
    known.namedByV24 = null;
    known.hintedFingerprintV24 = null;
    if (claim) {
      known.claimOrderV24 = ++claims;
    }
    return true;
  }

  /** Whether the source may have one more claim; its oldest one without a link gives way for it. */
  private boolean makeRoomAtSource(PeerList peerList, InetAddress source) {
    List<Peer> there =
        peerList.snapshot().stream().filter(peer -> isClaim(peer) && isAt(peer, source)).toList();
    return there.size() < CLAIMS_PER_SOURCE
        || there.stream()
            .filter(peer -> !hasLink(peer))
            .sorted(Comparator.comparingLong(peer -> peer.claimOrderV24))
            .anyMatch(peer -> drop(peerList, peer));
  }

  private static boolean isAt(Peer peer, InetAddress source) {
    return parse(peer.ip).map(AddressBookV24::sourceOf).filter(source::equals).isPresent();
  }

  private boolean hasLink(Peer peer) {
    Fingerprint node = peer.claimedFingerprintV24;
    return node != null && linked.test(node);
  }

  private boolean isDialable(InetAddress address, int port, String from) {
    return isPlausible(address, port, from)
        && !(port == serverContext.getPort()
            && !serverContext.isHidden()
            && (address.isLoopbackAddress() || Utils.isOwnHostAddress(address.getHostAddress())))
        && !isOwn(address.getHostAddress(), port);
  }

  private Optional<Peer> add(PeerList peerList, Peer peer, int ofItsSender, boolean inbound) {
    long addresses =
        peerList.snapshot().stream().filter(entry -> !(entry instanceof ServicePeerV24)).count();
    if (addresses >= Settings.MAX_PEERLIST_SIZE && !makeRoom(peerList, ofItsSender, inbound)) {
      return Optional.empty();
    }
    Peer before = peerList.add(peer);
    return Optional.of(before != null ? before : peer);
  }

  private static boolean isMerelyNamed(Peer peer) {
    return peer.namedByV24 != null && peer.fingerprintV24 == null;
  }

  private static boolean isClaim(Peer peer) {
    return peer.claimOrderV24 > 0 && peer.fingerprintV24 == null;
  }

  private static boolean isUnused(Peer peer) {
    return !peer.isConnected() && !peer.isConnecting && peer.linkV24 == null;
  }

  /**
   * @param ofNewcomer the merely named addresses the sender of the new one has; only a sender with
   *     more of them gives one up, so that no list takes the place of its own entries
   * @param inbound whether the new one is that of a node that has connected
   */
  private boolean makeRoom(PeerList peerList, int ofNewcomer, boolean inbound) {
    long now = nanoClock.getAsLong();
    Map<Fingerprint, List<Peer>> named = new HashMap<>();
    List<Peer> withoutLink = new ArrayList<>();
    List<Peer> withLink = new ArrayList<>();
    for (Peer peer : peerList.snapshot()) {
      if (peer instanceof ServicePeerV24 || !isUnused(peer)) {
        continue;
      }
      if (OutboundHandler.hasUsedUpRetries(peer)
          && !peer.wasLinkedV24Recently(now)
          && drop(peerList, peer)) {
        return true;
      }
      if (isMerelyNamed(peer)) {
        named.computeIfAbsent(peer.namedByV24, sender -> new ArrayList<>()).add(peer);
      }
      if (isClaim(peer)) {
        (hasLink(peer) ? withLink : withoutLink).add(peer);
      }
    }
    boolean ofNamed =
        named.values().stream()
            .filter(addresses -> addresses.size() > ofNewcomer)
            .max((one, other) -> Integer.compare(one.size(), other.size()))
            .map(
                largest ->
                    dropFarthest(
                        peerList,
                        largest.stream().map(peer -> new Of(peer, peer.hintedFingerprintV24))))
            .orElse(false);
    return ofNamed
        || dropOldest(peerList, withoutLink)
        || (inbound && dropOldest(peerList, withLink))
        || dropCrowded(peerList)
        // names get the place of a found address only while they fill less than a quarter
        || ((inbound
                || named.values().stream().mapToInt(List::size).sum()
                    < Settings.MAX_PEERLIST_SIZE / 4)
            && dropFarthestFound(peerList));
  }

  /** An address and the node it is found or said to be of. */
  private record Of(Peer peer, Fingerprint node) {}

  /** One of these, that of the node farthest from this one first. */
  private boolean dropFarthest(PeerList peerList, Stream<Of> addresses) {
    return addresses
        .sorted(Comparator.comparing(Of::node, neighbors.farthestFirst()))
        .anyMatch(of -> drop(peerList, of.peer()));
  }

  /** One found address of a node without a link that is neither wanted nor proven. */
  private boolean dropFarthestFound(PeerList peerList) {
    return dropFarthest(
        peerList,
        peerList.snapshot().stream()
            .filter(peer -> !(peer instanceof ServicePeerV24))
            .map(peer -> new Of(peer, NeighborsV24.foundAt(peer)))
            .filter(of -> of.node() != null && neighbors.expendable(of.node()))
            .filter(of -> !linked.test(of.node())));
  }

  /** One reached address of the source that has the most, if it has more than are kept. */
  private static boolean dropCrowded(PeerList peerList) {
    Map<InetAddress, List<Peer>> reached = new HashMap<>();
    for (Peer peer : peerList.snapshot()) {
      // for the size of the list one restored from the peers file counts as reached, as before
      if ((peer.fingerprintV24 != null || peer.savedFingerprintV24 != null)
          && !(peer instanceof ServicePeerV24)) {
        parse(peer.ip)
            .ifPresent(
                address ->
                    reached
                        .computeIfAbsent(sourceOf(address), source -> new ArrayList<>())
                        .add(peer));
      }
    }
    return reached.values().stream()
        .filter(there -> there.size() > REACHED_KEPT_PER_SOURCE)
        .max(Comparator.comparingInt(List::size))
        .map(there -> there.stream().anyMatch(peer -> drop(peerList, peer)))
        .orElse(false);
  }

  private static boolean dropOldest(PeerList peerList, List<Peer> claimed) {
    return claimed.stream()
        .sorted(Comparator.comparingLong(peer -> peer.claimOrderV24))
        .anyMatch(peer -> drop(peerList, peer));
  }

  /** Removes an address unless a connection or a dial has it by now; no dial starts afterwards. */
  private static boolean drop(PeerList peerList, Peer peer) {
    peer.writeBufferLock.lock();
    try {
      if (!isUnused(peer)) {
        return false;
      }
      peer.droppedV24 = true;
      return peerList.removeExact(peer);
    } finally {
      peer.writeBufferLock.unlock();
    }
  }

  /** A dial of this address has reached this node itself. */
  synchronized void ownAddress(String ip, int port) {
    String address = normalize(ip) + " " + port;
    // removed first, so that it becomes the youngest
    own.remove(address);
    own.put(address, nanoClock.getAsLong());
    if (own.size() > OWN_REMEMBERED) {
      own.remove(own.keySet().iterator().next());
    }
  }

  synchronized boolean isOwn(String ip, int port) {
    Long found = own.get(normalize(ip) + " " + port);
    return found != null && nanoClock.getAsLong() - found < OWN_FOR.toNanos();
  }

  /**
   * At most {@code limit} addresses to pass on to the node or client at {@code recipient}, in
   * random order, those this node has reached or has a link to first.
   */
  List<Address> shareable(String recipient, int limit) {
    return shareable(recipient, limit, null);
  }

  /** As above, for the node {@code near}: half of the addresses are those nearest to it. */
  List<Address> shareable(String recipient, int limit, Fingerprint near) {
    List<Address> known = new ArrayList<>();
    List<Address> claimed = new ArrayList<>();
    for (Peer peer : serverContext.getPeerList().snapshot()) {
      Fingerprint reached = peer.fingerprintV24;
      Fingerprint claim = peer.answeredV24 ? peer.claimedFingerprintV24 : null;
      Fingerprint node = reached != null ? reached : claim;
      if (node == null || peer instanceof ServicePeerV24) {
        continue;
      }
      // read once, the address of a peer can be taken away meanwhile
      String ip = peer.ip;
      int port = peer.port;
      List<Address> into = reached != null || linked.test(node) ? known : claimed;
      parse(ip)
          .filter(address -> isPlausible(address, port, recipient))
          .ifPresent(address -> into.add(new Address(address.getHostAddress(), port, node)));
    }
    SecureRandoms.shuffle(known);
    SecureRandoms.shuffle(claimed);
    known.addAll(claimed);
    return choose(known, limit, near, Address::node);
  }

  /**
   * At most {@code limit} of the candidates, in their order; for the node {@code near} half of them
   * are first those nearest to it.
   */
  static <T> List<T> choose(
      List<T> candidates, int limit, Fingerprint near, Function<T, Fingerprint> node) {
    if (near == null) {
      return candidates.subList(0, Math.min(limit, candidates.size()));
    }
    Set<T> chosen = new LinkedHashSet<>();
    candidates.stream()
        .filter(candidate -> !near.equals(node.apply(candidate)))
        .sorted(Comparator.comparing(node, nearestTo(near)))
        .limit(Math.min(limit, candidates.size()) / 2)
        .forEach(chosen::add);
    for (T candidate : candidates) {
      if (chosen.size() >= limit) {
        break;
      }
      chosen.add(candidate);
    }
    return List.copyOf(chosen);
  }

  /** By the XOR distance of the first 20 bytes of the fingerprints, the nearest first. */
  static Comparator<Fingerprint> nearestTo(Fingerprint target) {
    byte[] to = target.bytes();
    return Comparator.comparing(
        (Fingerprint node) -> {
          byte[] distance = Arrays.copyOf(node.bytes(), KademliaId.ID_LENGTH_BYTES);
          for (int i = 0; i < distance.length; i++) {
            distance[i] ^= to[i];
          }
          return distance;
        },
        Arrays::compareUnsigned);
  }
}
