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
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Peer lists on protocol 24 (the comments of {@code PeerInfoProto} in {@code commands.proto}).
 *
 * <p>A list names dialable addresses, each with the fingerprint found there and the {@code seq} of
 * the bundle held for it, and one entry without ip for the sender itself. It goes to nodes and
 * light clients and is read from nodes only. A fingerprint in it is a hint: it is never stored with
 * an address and takes no part in dialling. Which addresses are kept and passed on is up to the
 * {@link AddressBookV24}, what a higher {@code seq} sets off to the {@link BundleExchangeV24}.
 */
final class PeerListExchangeV24 {

  private final LinksV24 links;
  private final AddressBookV24 addresses;

  /** Null without a crypto policy. */
  private final BundleExchangeV24 exchange;

  /** Off only in tests of the links alone, which give a node its addresses themselves. */
  volatile boolean learnsInboundAddresses = true;

  PeerListExchangeV24(LinksV24 links, AddressBookV24 addresses, BundleExchangeV24 exchange) {
    this.links = links;
    this.addresses = addresses;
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
    addresses.inbound(link.node(), link.ip(), link.peerListenPort());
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
    for (AddressBookV24.Address address : addresses.shareable(command.link().ip(), room)) {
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
    command.link().send(CommandV24.SEND_PEERLIST.type(), list.build().toByteArray());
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
    for (PeerInfoProto entry : read) {
      Fingerprint node = fingerprintOf(entry);
      if (node != null && node.equals(own)) {
        continue;
      }
      if (!entry.getIp().isEmpty()) {
        addresses.named(sender, link.ip(), entry.getIp(), entry.getPort());
      } else if (!sender.equals(node)) {
        continue;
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

  private static Fingerprint fingerprintOf(PeerInfoProto entry) {
    ByteString bytes = entry.getFingerprint();
    return bytes.size() == Fingerprint.LENGTH ? new Fingerprint(bytes.toByteArray()) : null;
  }
}
