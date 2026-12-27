package im.redpanda.transport;

import com.google.protobuf.ByteString;
import com.google.protobuf.CodedOutputStream;
import com.google.protobuf.InvalidProtocolBufferException;
import im.redpanda.core.ServerContext;
import im.redpanda.crypto.identity.BundleVerifier;
import im.redpanda.crypto.identity.Fingerprint;
import im.redpanda.crypto.identity.IdentitySpeaker;
import im.redpanda.identity.crypt.Utils;
import im.redpanda.ops.Settings;
import im.redpanda.proto.PeerInfoProto;
import im.redpanda.proto.SendPeerList;
import im.redpanda.transport.v24.CommandV24;
import java.time.Duration;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Peer lists on protocol 24 (the comments of {@code PeerInfoProto} in {@code commands.proto}).
 *
 * <p>A list names dialable addresses, each with the fingerprint last authenticated there and the
 * {@code seq} of the bundle held for it, and one entry without ip for the sender itself. It goes to
 * nodes and light clients and is read from nodes only. A fingerprint in it is a hint: it is never
 * stored with an address and takes no part in dialling. A higher {@code seq} than the one of a held
 * bundle makes the node fetch the newer one.
 */
final class PeerListExchangeV24 {

  /** An IPv6 literal with an embedded IPv4 address is this long at most. */
  static final int MAX_IP_LENGTH = 45;

  /** How long until the bundle of one identity is fetched again on the word of others. */
  static final Duration REFETCH = Duration.ofMinutes(10);

  private static final int REMEMBERED = 1024;

  /** The addresses of one node that do not give way in a full list. */
  private static final int ADDRESSES_PER_NODE = 2;

  /**
   * @param ownSeq the {@code seq} the identity itself had named, 0 if the hint came from others
   */
  private record Asked(long nanos, long ownSeq) {}

  private final ServerContext serverContext;
  private final LinksV24 links;

  /** Null without a crypto policy, as is {@link #exchange}. */
  private final BundleVerifier bundles;

  private final BundleExchangeV24 exchange;

  /** The last fetch per identity, the oldest first out; guarded by itself. */
  private final Map<Fingerprint, Asked> asked =
      new LinkedHashMap<>() {
        @Override
        protected boolean removeEldestEntry(Map.Entry<Fingerprint, Asked> eldest) {
          return size() > REMEMBERED;
        }
      };

  /** Off only in tests of the links alone, which give a node its addresses themselves. */
  volatile boolean learnsInboundAddresses = true;

  PeerListExchangeV24(
      ServerContext serverContext,
      LinksV24 links,
      BundleVerifier bundles,
      BundleExchangeV24 exchange) {
    this.serverContext = serverContext;
    this.links = links;
    this.bundles = bundles;
    this.exchange = exchange;
  }

  void register(CommandDispatcherV24 commands) {
    commands.register(CommandV24.REQUEST_PEERLIST, null, this::send);
    commands.register(CommandV24.SEND_PEERLIST, SendPeerList.getDefaultInstance(), this::received);
  }

  /**
   * A node that has connected to this one becomes an address to dial: where it came from and the
   * port it says it listens on.
   */
  void attached(LinkV24 link) {
    if (!learnsInboundAddresses || link.isDialer() || link.isLightClient()) {
      return;
    }
    add(link.ip(), link.peerListenPort(), link.ip())
        .ifPresent(peer -> peer.claimedFingerprintV24 = link.node());
  }

  // ---------------------------------------------------------------------------------------------
  // sending

  private void send(CommandDispatcherV24.Request command) {
    SendPeerList.Builder list = SendPeerList.newBuilder();
    int length = 0;
    Optional<IdentitySpeaker> own = links.speaker();
    if (own.isPresent()) {
      PeerInfoProto self =
          PeerInfoProto.newBuilder()
              .setFingerprint(ByteString.copyFrom(own.get().fingerprint().bytes()))
              .setBundleSeq(own.get().seq())
              .build();
      list.addPeers(self);
      length = CodedOutputStream.computeMessageSize(1, self);
    }
    String recipient = command.link().ip();
    for (Peer peer : serverContext.getPeerList().snapshot()) {
      if (list.getPeersCount() >= Settings.MAX_PEERLIST_SIZE) {
        break;
      }
      // read once, the address of a peer can be taken away meanwhile
      String ip = peer.ip;
      int port = peer.port;
      if (peer instanceof ServicePeerV24
          || ip == null
          || ip.length() > MAX_IP_LENGTH
          || !Utils.isPlausibleAdvertisedAddress(ip, port, recipient)) {
        continue;
      }
      PeerInfoProto.Builder entry = PeerInfoProto.newBuilder().setIp(ip).setPort(port);
      Fingerprint node =
          peer.fingerprintV24 != null ? peer.fingerprintV24 : peer.claimedFingerprintV24;
      if (node != null) {
        entry.setFingerprint(ByteString.copyFrom(node.bytes()));
        heldSeq(node).ifPresent(entry::setBundleSeq);
      }
      PeerInfoProto built = entry.build();
      length += CodedOutputStream.computeMessageSize(1, built);
      if (!command.link().fits(CommandV24.SEND_PEERLIST.type(), length)) {
        break;
      }
      list.addPeers(built);
    }
    command.link().send(CommandV24.SEND_PEERLIST.type(), list.build().toByteArray());
  }

  private Optional<Long> heldSeq(Fingerprint node) {
    if (bundles == null) {
      return Optional.empty();
    }
    return bundles.find(node).map(bundle -> bundle.content().seq());
  }

  // ---------------------------------------------------------------------------------------------
  // receiving

  private void received(CommandDispatcherV24.Request command)
      throws InvalidProtocolBufferException {
    LinkV24 link = command.link();
    if (link.isLightClient()) {
      link.countSkipped();
      return;
    }
    List<PeerInfoProto> entries = SendPeerList.parseFrom(command.body()).getPeersList();
    Fingerprint sender = link.node();
    Fingerprint own = links.speaker().map(IdentitySpeaker::fingerprint).orElse(null);
    // one hint per identity and list: the highest
    Map<Fingerprint, Long> hints = new HashMap<>();
    for (PeerInfoProto entry :
        entries.subList(0, Math.min(entries.size(), Settings.MAX_PEERLIST_SIZE))) {
      Fingerprint node = fingerprintOf(entry);
      if (entry.getIp().isEmpty()) {
        if (!sender.equals(node)) {
          continue;
        }
      } else if (node != null && node.equals(own)
          || add(entry.getIp(), entry.getPort(), link.ip()).isEmpty()) {
        continue;
      }
      // a uint64 above 2^63-1 reads as negative and counts as not known
      if (node != null && entry.getBundleSeq() > 0) {
        hints.merge(node, entry.getBundleSeq(), Math::max);
      }
    }
    hints.forEach((node, seq) -> hinted(node, seq, node.equals(sender)));
  }

  private static Fingerprint fingerprintOf(PeerInfoProto entry) {
    ByteString bytes = entry.getFingerprint();
    return bytes.size() == Fingerprint.LENGTH ? new Fingerprint(bytes.toByteArray()) : null;
  }

  /**
   * The entry of the peer list for an address a node has named, added if it is new; empty if the
   * address is not one to dial or there is no room.
   */
  private Optional<Peer> add(String ip, int port, String from) {
    if (ip.length() > MAX_IP_LENGTH
        || !Utils.isPlausibleAdvertisedAddress(ip, port, from)
        || port == serverContext.getPort() && Utils.isOwnHostAddress(ip)) {
      return Optional.empty();
    }
    PeerList peerList = serverContext.getPeerList();
    Peer known = peerList.getByAddress(ip, port);
    if (known != null) {
      return Optional.of(known);
    }
    if (peerList.size() >= Settings.MAX_PEERLIST_SIZE && !makeRoom(peerList)) {
      return Optional.empty();
    }
    Peer peer = new Peer(ip, port);
    Peer before = peerList.add(peer);
    return Optional.of(before != null ? before : peer);
  }

  /**
   * Lets one address without a connection give way in a full list: one that has used up its
   * retries, or else one of a node that has more than {@link #ADDRESSES_PER_NODE} of them.
   */
  private static boolean makeRoom(PeerList peerList) {
    Map<Fingerprint, Integer> addresses = new HashMap<>();
    Peer further = null;
    for (Peer peer : peerList.snapshot()) {
      if (peer instanceof ServicePeerV24) {
        continue;
      }
      boolean unused = !peer.isConnected() && !peer.isConnecting && peer.linkV24 == null;
      if (unused && OutboundHandler.hasUsedUpRetries(peer)) {
        return peerList.removeExact(peer);
      }
      Fingerprint node = peer.fingerprintV24;
      if (node != null && addresses.merge(node, 1, Integer::sum) > ADDRESSES_PER_NODE && unused) {
        further = peer;
      }
    }
    return further != null && peerList.removeExact(further);
  }

  /**
   * A list has named this {@code seq} for an identity. A newer bundle than the one held is fetched,
   * once in {@link #REFETCH} for each identity, and also when the identity itself names a higher
   * one than it has before. Identities without a held bundle are left alone.
   */
  private void hinted(Fingerprint node, long seq, boolean fromItself) {
    Optional<Long> held = heldSeq(node);
    if (held.isEmpty() || seq <= held.get()) {
      return;
    }
    long now = links.nanoTime();
    synchronized (asked) {
      Asked last = asked.get(node);
      if (last != null
          && now - last.nanos() < REFETCH.toNanos()
          && !(fromItself && seq > last.ownSeq())) {
        return;
      }
    }
    // only a request that was sent counts: without a link to ask, the next list tries again
    if (exchange.refresh(node, held.get())) {
      synchronized (asked) {
        asked.put(node, new Asked(now, fromItself ? seq : 0));
      }
    }
  }
}
