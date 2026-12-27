package im.redpanda.transport;

import im.redpanda.core.ServerContext;
import im.redpanda.crypto.identity.Fingerprint;
import im.redpanda.identity.crypt.Utils;
import im.redpanda.ops.Settings;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.LongSupplier;

/**
 * The rules for the dialable addresses of a node on protocol 24, which live in its {@link
 * PeerList}.
 *
 * <ul>
 *   <li>An address is brought into the form of {@link InetAddress} once and checked, compared and
 *       stored in that form. Only IP literals are read, so nothing is looked up.
 *   <li>An address comes from the configuration, from a node that has connected ({@code inbound})
 *       or from a peer list ({@code named}). Only addresses this node has reached itself and those
 *       of inbound nodes are passed on.
 *   <li>A merely named address is one that was read from a list and never reached. There are at
 *       most {@link #NAMED_PER_SENDER} of them per sender and {@link #NAMED_PER_IP} per ip.
 *   <li>In a full list an address whose dials have failed gives way, or else a merely named one of
 *       the sender that has the most of them, if the new one comes from a sender with fewer.
 *   <li>An address that has turned out to be the node's own is not taken again.
 * </ul>
 */
final class AddressBookV24 {

  /** An IPv6 literal with an embedded IPv4 address is this long at most. */
  static final int MAX_IP_LENGTH = 45;

  static final int NAMED_PER_SENDER = 20;

  static final int NAMED_PER_IP = 4;

  private static final int OWN_REMEMBERED = 64;

  /** An address to pass on, with the node found or claimed there, or null. */
  record Address(String ip, int port, Fingerprint node) {}

  private final ServerContext serverContext;
  private final LongSupplier nanoClock;

  /** Addresses that have led back to this node, the oldest first out; guarded by this. */
  private final Set<String> own = new LinkedHashSet<>();

  AddressBookV24(ServerContext serverContext, LongSupplier nanoClock) {
    this.serverContext = serverContext;
    this.nanoClock = nanoClock;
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
    int ofSender = 0;
    int atIp = 0;
    for (Peer peer : peerList.snapshot()) {
      if (isMerelyNamed(peer)) {
        ofSender += sender.equals(peer.namedByV24) ? 1 : 0;
        atIp += normalized.equals(peer.ip) ? 1 : 0;
      }
    }
    if (ofSender >= NAMED_PER_SENDER || atIp >= NAMED_PER_IP) {
      return Optional.empty();
    }
    Peer peer = new Peer(normalized, port);
    peer.namedByV24 = sender;
    return add(peerList, peer, ofSender);
  }

  /**
   * A node has connected: the ip it came from and the port it says it listens on. One claimed
   * address that was never reached is kept per node.
   */
  synchronized void inbound(Fingerprint node, String ip, int port) {
    Optional<InetAddress> address = parse(ip);
    if (address.isEmpty() || !isDialable(address.get(), port, ip)) {
      return;
    }
    String normalized = address.get().getHostAddress();
    PeerList peerList = serverContext.getPeerList();
    Peer known = peerList.getByAddress(normalized, port);
    if (known != null) {
      known.claimedFingerprintV24 = node;
      known.namedByV24 = null;
      return;
    }
    for (Peer peer : peerList.snapshot()) {
      if (node.equals(peer.claimedFingerprintV24) && peer.fingerprintV24 == null) {
        drop(peerList, peer);
      }
    }
    Peer peer = new Peer(normalized, port);
    peer.claimedFingerprintV24 = node;
    add(peerList, peer, 0);
  }

  private boolean isDialable(InetAddress address, int port, String from) {
    return isPlausible(address, port, from)
        && !(port == serverContext.getPort()
            && (address.isLoopbackAddress() || Utils.isOwnHostAddress(address.getHostAddress())))
        && !isOwn(address.getHostAddress(), port);
  }

  private Optional<Peer> add(PeerList peerList, Peer peer, int ofItsSender) {
    if (peerList.size() >= Settings.MAX_PEERLIST_SIZE && !makeRoom(peerList, ofItsSender)) {
      return Optional.empty();
    }
    Peer before = peerList.add(peer);
    return Optional.of(before != null ? before : peer);
  }

  private static boolean isMerelyNamed(Peer peer) {
    return peer.namedByV24 != null && peer.fingerprintV24 == null;
  }

  private static boolean isUnused(Peer peer) {
    return !peer.isConnected() && !peer.isConnecting && peer.linkV24 == null;
  }

  /**
   * @param ofNewcomer the merely named addresses the sender of the new one has; only a sender with
   *     more of them gives one up, so that no list takes the place of its own entries
   */
  private boolean makeRoom(PeerList peerList, int ofNewcomer) {
    long now = nanoClock.getAsLong();
    Map<Fingerprint, List<Peer>> named = new HashMap<>();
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
    }
    return named.values().stream()
        .filter(addresses -> addresses.size() > ofNewcomer)
        .max((one, other) -> Integer.compare(one.size(), other.size()))
        .map(largest -> largest.stream().anyMatch(peer -> drop(peerList, peer)))
        .orElse(false);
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
    own.add(normalize(ip) + " " + port);
    if (own.size() > OWN_REMEMBERED) {
      own.remove(own.iterator().next());
    }
  }

  synchronized boolean isOwn(String ip, int port) {
    return own.contains(normalize(ip) + " " + port);
  }

  /** At most {@code limit} addresses to pass on to the node or client at {@code recipient}. */
  List<Address> shareable(String recipient, int limit) {
    List<Address> addresses = new ArrayList<>();
    for (Peer peer : serverContext.getPeerList().snapshot()) {
      if (addresses.size() >= limit) {
        break;
      }
      Fingerprint node =
          peer.fingerprintV24 != null ? peer.fingerprintV24 : peer.claimedFingerprintV24;
      if (node == null || peer instanceof ServicePeerV24) {
        continue;
      }
      // read once, the address of a peer can be taken away meanwhile
      String ip = peer.ip;
      int port = peer.port;
      parse(ip)
          .filter(address -> isPlausible(address, port, recipient))
          .ifPresent(address -> addresses.add(new Address(address.getHostAddress(), port, node)));
    }
    return addresses;
  }
}
