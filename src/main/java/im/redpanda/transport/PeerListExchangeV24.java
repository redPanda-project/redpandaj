package im.redpanda.transport;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import im.redpanda.crypto.identity.Fingerprint;
import im.redpanda.crypto.identity.IdentitySpeaker;
import im.redpanda.identity.crypt.SecureRandoms;
import im.redpanda.ops.Settings;
import im.redpanda.proto.PeerInfoProto;
import im.redpanda.proto.SendPeerList;
import im.redpanda.transport.v24.CommandV24;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Peer lists on protocol 24 (the comments of {@code PeerInfoProto} in {@code commands.proto}).
 *
 * <p>A list names dialable addresses, each with the fingerprint found there and the {@code seq} of
 * the bundle held for it, and entries without ip: one for the sender itself and some for nodes
 * nobody can dial, at most a third of the list. It goes to nodes and light clients and is read from
 * nodes only. A node gets half of it nearest to its own fingerprint, and takes the addresses
 * nearest to its own first. A fingerprint in it is a hint and never a proof. Which addresses are
 * kept and passed on is up to the {@link AddressBookV24}, what a higher {@code seq} sets off to the
 * {@link BundleExchangeV24}.
 */
final class PeerListExchangeV24 {

  private final LinksV24 links;
  private final AddressBookV24 addresses;

  /** Null without a crypto policy. */
  private final BundleExchangeV24 exchange;

  final DialBackV24 dialBack;

  /** The addresses a node takes first: those nearest to it. */
  static final int NEAREST_TAKEN_FIRST = 10;

  /** Off only in tests of the links alone, which give a node its addresses themselves. */
  volatile boolean learnsInboundAddresses = true;

  PeerListExchangeV24(LinksV24 links, AddressBookV24 addresses, BundleExchangeV24 exchange) {
    this.links = links;
    this.addresses = addresses;
    this.exchange = exchange;
    this.dialBack = new DialBackV24(addresses);
  }

  void tick(long now) {
    dialBack.tick(now);
  }

  void stop() {
    dialBack.stop();
  }

  void register(CommandDispatcherV24 commands) {
    commands.register(CommandV24.REQUEST_PEERLIST, null, this::send);
    commands.register(CommandV24.SEND_PEERLIST, SendPeerList.getDefaultInstance(), this::received);
  }

  /**
   * A node that has connected to this one becomes an address to dial: where it came from and the
   * port it says it listens on. Whether it answers there is tried once; with port 0 there is
   * nothing to try.
   */
  void attached(LinkV24 link) {
    if (!learnsInboundAddresses || link.isDialer() || link.isLightClient()) {
      return;
    }
    int port = link.peerListenPort();
    if (port == 0) {
      addresses.listensNowhere(link.node(), link.address());
    } else if (addresses.inbound(link.node(), link.ip(), port).isPresent()) {
      dialBack.add(link);
    }
  }

  // ---------------------------------------------------------------------------------------------
  // sending

  private void send(CommandDispatcherV24.Request command) {
    SendPeerList.Builder list = SendPeerList.newBuilder();
    Optional<IdentitySpeaker> own = links.speaker();
    if (own.isPresent()) {
      list.addPeers(
          PeerInfoProto.newBuilder()
              .setFingerprint(ByteString.copyFrom(own.get().fingerprint().bytes()))
              .setBundleSeq(own.get().seq()));
    }
    int room = Settings.MAX_PEERLIST_SIZE - list.getPeersCount();
    Fingerprint near = command.link().isLightClient() ? null : command.link().node();
    List<PeerInfoProto> nameless = nameless(command.link().node());
    // at most a third of the list: half as many as the sender and the addresses together
    int most = Math.min(nameless.size(), Settings.MAX_PEERLIST_SIZE / 3);
    List<AddressBookV24.Address> dialable =
        addresses.shareable(command.link().ip(), room - most, near);
    int taken = Math.min(most, (list.getPeersCount() + dialable.size()) / 2);
    for (AddressBookV24.Address address : dialable) {
      PeerInfoProto.Builder entry =
          PeerInfoProto.newBuilder()
              .setIp(address.ip())
              .setPort(address.port())
              .setFingerprint(ByteString.copyFrom(address.node().bytes()));
      if (exchange != null) {
        exchange.heldSeq(address.node()).ifPresent(entry::setBundleSeq);
      }
      list.addPeers(entry);
    }
    list.addAllPeers(
        AddressBookV24.choose(nameless, taken, near, PeerListExchangeV24::fingerprintOf));
    command.link().send(CommandV24.SEND_PEERLIST.type(), list.build().toByteArray());
  }

  /** Entries without ip for the nodes nobody can dial whose bundle is held, in random order. */
  private List<PeerInfoProto> nameless(Fingerprint recipient) {
    List<PeerInfoProto> entries = new ArrayList<>();
    if (exchange == null) {
      return entries;
    }
    for (Fingerprint node : addresses.nameless()) {
      if (node.equals(recipient)) {
        continue;
      }
      exchange
          .heldSeq(node)
          .ifPresent(
              seq ->
                  entries.add(
                      PeerInfoProto.newBuilder()
                          .setFingerprint(ByteString.copyFrom(node.bytes()))
                          .setBundleSeq(seq)
                          .build()));
    }
    SecureRandoms.shuffle(entries);
    return entries;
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
    List<PeerInfoProto> read =
        new ArrayList<>(entries.subList(0, Math.min(entries.size(), Settings.MAX_PEERLIST_SIZE)));
    // a sender has only so many addresses taken: which of them must not depend on their order
    SecureRandoms.shuffle(read);
    nearestFirst(read, own);
    for (PeerInfoProto entry : read) {
      Fingerprint node = fingerprintOf(entry);
      if (node != null && node.equals(own)) {
        continue;
      }
      // without ip there is nothing to dial, only the hint of a bundle
      if (!entry.getIp().isEmpty()) {
        Optional<Peer> peer = addresses.named(sender, link.ip(), entry.getIp(), entry.getPort());
        if (node != null) {
          peer.ifPresent(named -> named.hintedV24(node));
        }
      }
      // a uint64 above 2^63-1 reads as negative and counts as not known
      if (node != null && entry.getBundleSeq() > 0) {
        hints.merge(node, entry.getBundleSeq(), Math::max);
      }
    }
    if (exchange != null) {
      hints.forEach((node, seq) -> exchange.hinted(link, node, seq));
    }
  }

  /** Moves the addresses named for the nodes nearest to {@code own} to the front. */
  private static void nearestFirst(List<PeerInfoProto> entries, Fingerprint own) {
    if (own == null) {
      return;
    }
    List<PeerInfoProto> nearest =
        entries.stream()
            .filter(entry -> !entry.getIp().isEmpty() && fingerprintOf(entry) != null)
            .filter(entry -> !own.equals(fingerprintOf(entry)))
            .sorted(
                Comparator.comparing(
                    PeerListExchangeV24::fingerprintOf, AddressBookV24.nearestTo(own)))
            .limit(NEAREST_TAKEN_FIRST)
            .toList();
    nearest.forEach(entries::remove);
    entries.addAll(0, nearest);
  }

  private static Fingerprint fingerprintOf(PeerInfoProto entry) {
    ByteString bytes = entry.getFingerprint();
    return bytes.size() == Fingerprint.LENGTH ? new Fingerprint(bytes.toByteArray()) : null;
  }
}
