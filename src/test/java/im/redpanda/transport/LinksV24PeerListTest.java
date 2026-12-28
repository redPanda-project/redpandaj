package im.redpanda.transport;

import static im.redpanda.transport.LinkTestNodes.await;
import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import im.redpanda.core.Command;
import im.redpanda.core.ServerContext;
import im.redpanda.crypto.identity.Fingerprint;
import im.redpanda.identity.NodeId;
import im.redpanda.ops.Settings;
import im.redpanda.proto.PeerInfoProto;
import im.redpanda.proto.SendPeerList;
import im.redpanda.transport.BundleNodesV24.Side;
import im.redpanda.transport.v24.CommandV24;
import java.io.IOException;
import java.net.ServerSocket;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** Peer lists on protocol 24, the addresses of nodes that connect, and what a list sets off. */
class LinksV24PeerListTest {

  private static final byte SEND = CommandV24.SEND_PEERLIST.type();

  private final BundleNodesV24 nodes = new BundleNodesV24();

  @AfterEach
  void tearDown() throws IOException {
    nodes.close();
  }

  static PeerInfoProto.Builder entry(String ip, int port) {
    return PeerInfoProto.newBuilder().setIp(ip).setPort(port);
  }

  static PeerInfoProto.Builder entry(String ip, int port, Fingerprint node, long seq) {
    return entry(ip, port).setFingerprint(ByteString.copyFrom(node.bytes())).setBundleSeq(seq);
  }

  /** The entry of a sender for itself, or a hint without an address. */
  static PeerInfoProto.Builder self(Fingerprint node, long seq) {
    return PeerInfoProto.newBuilder()
        .setFingerprint(ByteString.copyFrom(node.bytes()))
        .setBundleSeq(seq);
  }

  /**
   * Sends a list and waits until it has been read: a request follows it on the same link, and a
   * link runs its commands one after another.
   */
  static void deliver(Side from, Side to, List<PeerInfoProto> entries) {
    LinkV24 link = from.linkTo(to);
    AtomicInteger answers = new AtomicInteger();
    from.node
        .links
        .commands()
        .register(CommandV24.SEND_PEERLIST, null, request -> answers.incrementAndGet());
    link.send(SEND, SendPeerList.newBuilder().addAllPeers(entries).build().toByteArray());
    link.send(CommandV24.REQUEST_PEERLIST.type(), new byte[0]);
    await(() -> answers.get() == 1);
  }

  /** Counts the peer lists a node gets, keeping what the list handler does. */
  private static final class Lists {
    final List<SendPeerList> received = new CopyOnWriteArrayList<>();

    Lists(Side side) {
      CommandDispatcherV24 commands = side.node.links.commands();
      commands.register(
          CommandV24.SEND_PEERLIST,
          null,
          request -> {
            try {
              received.add(SendPeerList.parseFrom(request.body()));
            } catch (InvalidProtocolBufferException e) {
              throw new AssertionError(e);
            }
          });
    }
  }

  private static SendPeerList listOf(Side from, Side to, Lists lists) {
    int before = lists.received.size();
    from.linkTo(to).send(CommandV24.REQUEST_PEERLIST.type(), new byte[0]);
    await(() -> lists.received.size() > before);
    return lists.received.getLast();
  }

  private static Peer at(Side side, int port) {
    return side.node.context.getPeerList().getByAddress("127.0.0.1", port);
  }

  /**
   * Waits until {@code side} has the address of a node that has dialled it: the link takes services
   * shortly before that address goes into the list.
   */
  private static void awaitAddress(Side side, Side dialer) {
    await(() -> at(side, dialer.node.port) != null);
  }

  private static long addresses(PeerList list) {
    return list.snapshot().stream().filter(peer -> !(peer instanceof ServicePeerV24)).count();
  }

  private static int closedPort() throws IOException {
    try (ServerSocket socket = new ServerSocket(0)) {
      return socket.getLocalPort();
    }
  }

  @Test
  void aListNamesTheSenderAndTheDialableAddressesWithFingerprintAndSeq() {
    Side asker = nodes.side();
    Side node = nodes.side();
    Side other = nodes.side();
    node.connect(other);
    Lists lists = new Lists(asker);
    asker.connect(node);

    SendPeerList list = listOf(asker, node, lists);

    PeerInfoProto own = list.getPeers(0);
    assertThat(own.getIp()).isEmpty();
    assertThat(own.getFingerprint().toByteArray()).isEqualTo(node.fingerprint().bytes());
    assertThat(own.getBundleSeq()).isEqualTo(node.seq());
    assertThat(list.getPeersList().subList(1, list.getPeersCount()))
        .extracting(PeerInfoProto::getPort)
        // the one it has dialled, and the one that has dialled it
        .containsExactlyInAnyOrder(other.node.port, asker.node.port);
    assertThat(list.getPeersList())
        .allSatisfy(
            peer -> {
              assertThat(peer.hasNodeId()).isFalse();
              assertThat(peer.getEncryptionPublicKey().isEmpty()).isTrue();
              assertThat(peer.getFingerprint().size()).isEqualTo(Fingerprint.LENGTH);
              assertThat(peer.getBundleSeq()).isPositive();
            });
  }

  @Test
  void anInboundNodeBecomesAnAddressWithAClaimAndIsDialledOnce() {
    Side dialer = nodes.side();
    Side accepting = nodes.side();
    dialer.connect(accepting);
    await(() -> at(accepting, dialer.node.port) != null);
    Peer learned = at(accepting, dialer.node.port);
    await(() -> learned.claimedFingerprintV24 != null);
    assertThat(learned.claimedFingerprintV24).isEqualTo(dialer.fingerprint());
    // a claim is no authentication: the address is dialled
    assertThat(learned.fingerprintV24).isNull();
    assertThat(learned.getNodeId()).isNull();

    new OutboundHandler(accepting.node.context).runOnce();

    await(() -> !learned.isConnecting && learned.linkV24 == null);
    assertThat(learned.fingerprintV24).isEqualTo(dialer.fingerprint());
    assertThat(learned.retries).isZero();
    int accepted = dialer.node.accepted.get();
    new OutboundHandler(accepting.node.context).runOnce();
    assertThat(learned.isConnecting).isFalse();
    assertThat(dialer.node.accepted).hasValue(accepted);
  }

  @Test
  void threeNodesInAChainFindAndLinkEachOther() {
    Side first = nodes.side();
    Side middle = nodes.side();
    Side last = nodes.side();
    first.connect(middle);
    last.connect(middle);
    await(() -> at(middle, first.node.port) != null && at(middle, last.node.port) != null);

    first.requestPeerList();
    await(() -> at(first, last.node.port) != null);
    new OutboundHandler(first.node.context).runOnce();

    first.linkTo(last);
    last.linkTo(first);
  }

  @Test
  void aRenewedBundleIsFetchedByTheNeighbourAndByTheNodeBehindIt() {
    Side renewing = nodes.side();
    Side neighbour = nodes.side();
    Side behind = nodes.side();
    neighbour.connect(renewing);
    behind.connect(renewing);
    renewing.linkTo(behind).close("test");
    await(() -> behind.node.established().isEmpty() && renewing.node.established().size() == 1);
    assertThat(behind.heldSeq(renewing)).isEqualTo(renewing.seq());
    renewing.renew();

    // one round: the neighbour has one node to ask, the renewing one
    neighbour.requestPeerList();
    await(() -> neighbour.heldSeq(renewing) == renewing.seq());

    // the next one: the node behind hears the new seq from the neighbour and gets the bundle there
    behind.connect(neighbour);
    assertThat(behind.heldSeq(renewing)).isLessThan(renewing.seq());
    behind.requestPeerList();
    await(() -> behind.heldSeq(renewing) == renewing.seq());
  }

  @Test
  void unknownIdentitiesAndSeqsThatSayNothingAreNotFetched() {
    Side node = nodes.side();
    Side sender = nodes.side();
    Side known = nodes.side();
    known.connect(node);
    sender.connect(node);
    BundleExchangeV24 exchange = node.node.links.bundleExchange();
    Fingerprint unknown = new Fingerprint(new byte[Fingerprint.LENGTH]);

    deliver(
        sender,
        node,
        List.of(
            entry("192.0.2.1", 1, unknown, Long.MAX_VALUE).build(),
            entry("192.0.2.1", 2, known.fingerprint(), 0).build(),
            entry("192.0.2.1", 3, known.fingerprint(), node.heldSeq(known)).build(),
            // 2^63 and above
            entry("192.0.2.1", 4, known.fingerprint(), Long.MIN_VALUE).build(),
            entry("192.0.2.1", 5, known.fingerprint(), -1).build(),
            // the entry without ip describes the sender and nobody else
            self(known.fingerprint(), Long.MAX_VALUE).build()));

    assertThat(exchange.openFetches()).isZero();
    // the list has been read: four of the named addresses of one ip are taken
    assertThat(node.node.context.getPeerList().snapshot())
        .filteredOn(peer -> peer.ip.equals("192.0.2.1"))
        .hasSize(AddressBookV24.NAMED_PER_SOURCE);
  }

  @Test
  void aPoisonedListAddsOnlyDialableAddressesAndKeepsNoFingerprint() throws IOException {
    Side node = nodes.side();
    Side liar = nodes.side();
    Side connected = nodes.side();
    Peer authentic = node.dial(connected);
    node.linkTo(connected);
    liar.connect(node);
    awaitAddress(node, liar);
    PeerList list = node.node.context.getPeerList();
    int foreign = closedPort();
    List<PeerInfoProto> poisoned =
        new ArrayList<>(
            List.of(
                // a connected node on a foreign address
                entry("127.0.0.1", foreign, connected.fingerprint(), 1).build(),
                // another node at an authenticated address
                entry("127.0.0.1", connected.node.port, liar.fingerprint(), 1).build(),
                entry("127.0.0.1", node.node.port).build(),
                entry("192.0.2.2", 1, node.fingerprint(), 1).build(),
                entry("1".repeat(46), 1).build(),
                entry("192.0.2.3", 0).build(),
                entry("192.0.2.3", 70000).build(),
                entry("0.0.0.0", 1).build(),
                entry("example.org", 1).build(),
                entry("192.0.2.4", 1).setFingerprint(ByteString.copyFrom(new byte[31])).build()));
    int before = list.size();

    deliver(liar, node, poisoned);

    assertThat(list.size()).isEqualTo(before + 2);
    Peer hinted = list.getByAddress("127.0.0.1", foreign);
    assertThat(hinted.fingerprintV24).isNull();
    assertThat(hinted.claimedFingerprintV24).isNull();
    assertThat(hinted.getNodeId()).isNull();
    assertThat(authentic.fingerprintV24).isEqualTo(connected.fingerprint());
    assertThat(list.getByAddress("192.0.2.4", 1)).isNotNull();

    List<PeerInfoProto> thousands = new ArrayList<>();
    for (int i = 0; i < 2000; i++) {
      thousands.add(entry("192.0.2." + (i % 250), 1000 + i).build());
    }
    deliver(liar, node, thousands);
    // two of them stand already: the address on a foreign port and 192.0.2.4
    assertThat(list.size()).isEqualTo(before + AddressBookV24.NAMED_PER_SENDER);
  }

  @Test
  void deadAddressesAtTheStartOfAListDoNotHideTheOneBehindThem() {
    Side node = nodes.side();
    Side sender = nodes.side();
    sender.connect(node);
    PeerList list = node.node.context.getPeerList();
    List<PeerInfoProto> entries = new ArrayList<>();
    for (int i = 1; i <= 25; i++) {
      entries.add(entry("192.0.2." + i, 9).build());
    }
    entries.add(entry("198.51.100.1", 9).build());

    for (int round = 0; round < 50 && list.getByAddress("198.51.100.1", 9) == null; round++) {
      deliver(sender, node, entries);
      // as after their dials have failed
      list.snapshot().stream()
          .filter(peer -> peer.ip.startsWith("192."))
          .forEach(list::removeExact);
    }

    assertThat(list.getByAddress("198.51.100.1", 9)).isNotNull();
  }

  @Test
  void aListIsReadAndSentUpToTheLimit() {
    Side node = nodes.side();
    Side sender = nodes.side();
    sender.connect(node);
    PeerList list = node.node.context.getPeerList();
    List<PeerInfoProto> entries = new ArrayList<>();
    for (int i = 0; i < Settings.MAX_PEERLIST_SIZE; i++) {
      entries.add(entry("example.org", 1 + i).build());
    }
    entries.add(entry("192.0.2.7", 1).build());

    deliver(sender, node, entries);
    assertThat(list.getByAddress("192.0.2.7", 1)).isNull();

    // delivering has put a handler of its own in place
    Lists lists = new Lists(sender);
    for (int i = 0; i < Settings.MAX_PEERLIST_SIZE + 10; i++) {
      Peer reached = new Peer("192.0.2.1", 1000 + i);
      reached.authenticatedV24(sender.fingerprint(), 0);
      list.add(reached);
    }
    assertThat(listOf(sender, node, lists).getPeersCount()).isEqualTo(Settings.MAX_PEERLIST_SIZE);
  }

  @Test
  void anAddressConfiguredAgainAfterItLedBackToTheNodeIsNotDialled() {
    Side node = nodes.side();
    Peer own = node.dial(node);
    PeerList list = node.node.context.getPeerList();
    await(() -> !list.snapshot().contains(own));
    int accepted = node.node.accepted.get();
    Peer again = new Peer("127.0.0.1", node.node.port);
    list.add(again);

    new OutboundHandler(node.node.context).runOnce();

    assertThat(again.isConnecting).isFalse();
    assertThat(list.snapshot()).doesNotContain(again);
    assertThat(node.node.accepted).hasValue(accepted);
  }

  @Test
  void anAddressThatHasUsedUpItsRetriesGivesWayInAFullList() {
    Side node = nodes.side();
    Side sender = nodes.side();
    sender.connect(node);
    awaitAddress(node, sender);
    PeerList list = node.node.context.getPeerList();
    for (int i = 0; addresses(list) < Settings.MAX_PEERLIST_SIZE; i++) {
      list.add(new Peer("192.0.2.1", 1000 + i));
    }
    Peer exhausted = list.getByAddress("192.0.2.1", 1000);
    exhausted.retries = 5;

    deliver(sender, node, List.of(entry("192.0.2.9", 1).build(), entry("192.0.2.9", 2).build()));

    assertThat(list.snapshot()).filteredOn(peer -> peer.ip.equals("192.0.2.9")).hasSize(1);
    assertThat(list.snapshot()).doesNotContain(exhausted);
    assertThat(addresses(list)).isEqualTo(Settings.MAX_PEERLIST_SIZE);
  }

  @Test
  void addressesKeptForAnEarlierLinkDoNotHoldTheSeedsBack() throws IOException {
    Side node = nodes.side();
    PeerList list = node.node.context.getPeerList();
    for (int i = 0; i < 6; i++) {
      Peer kept = new Peer("127.0.0.1", closedPort());
      kept.retries = 20;
      kept.linkedV24(node.node.links.nanoTime());
      list.add(kept);
    }
    int seed = closedPort();
    String[] configured = Settings.knownNodes;
    Settings.knownNodes = new String[] {"127.0.0.1:" + seed};
    try {
      new OutboundHandler(node.node.context).round();
    } finally {
      Settings.knownNodes = configured;
    }

    assertThat(list.getByAddress("127.0.0.1", seed)).isNotNull();
  }

  @Test
  void aLightClientThatNamesAPortDoesNotBecomeAnAddress() throws Exception {
    Side node = nodes.side();
    node.lightClient();
    LinkV24 link = node.node.established().getFirst();
    int before = node.node.context.getPeerList().size();
    var port = LinkV24.class.getDeclaredField("peerListenPort");
    port.setAccessible(true);
    port.setInt(link, 4711);

    node.node.links.peerLists().attached(link);

    assertThat(node.node.context.getPeerList().size()).isEqualTo(before);
  }

  @Test
  void aLightClientGetsAListAndItsOwnListIsNotRead() throws Exception {
    Side node = nodes.side();
    Side other = nodes.side();
    node.connect(other);
    LightClientV24 client = node.lightClient();
    int before = node.node.context.getPeerList().size();

    client.send(CommandV24.REQUEST_PEERLIST, new byte[0]);
    SendPeerList list = SendPeerList.parseFrom(client.next(CommandV24.SEND_PEERLIST));
    assertThat(list.getPeersList())
        .extracting(PeerInfoProto::getPort)
        .containsExactly(0, other.node.port);

    client.send(
        CommandV24.SEND_PEERLIST,
        SendPeerList.newBuilder().addPeers(entry("192.0.2.1", 1)).build().toByteArray());
    assertThat(client.commandsUntilPong()).isEmpty();
    assertThat(node.node.context.getPeerList().size()).isEqualTo(before);

    // the job of the node never asks a light client
    other.linkTo(node).close("test");
    await(() -> node.node.established().size() == 1);
    node.requestPeerList();
    assertThat(client.commandsUntilPong()).isEmpty();
  }

  @Test
  void protocol23NeitherSetsNorReadsFingerprintAndSeq() throws Exception {
    ServerContext context = ServerContext.buildDefaultServerContext();
    context.getPeerList().add(new Peer("192.0.2.1", 1));
    List<byte[]> sent = new ArrayList<>();
    Peer asking =
        new Peer("192.0.2.2", 2, new NodeId()) {
          @Override
          public boolean enqueueFrame(byte command, byte[] payload) {
            assertThat(command).isEqualTo(Command.SEND_PEERLIST);
            sent.add(payload);
            return true;
          }
        };
    PeerExchangeHandler handler = new PeerExchangeHandler(context);

    handler.handleRequestPeerList(asking);
    handler.handleSendPeerList(
        asking,
        SendPeerList.newBuilder()
            .addPeers(entry("192.0.2.3", 3, new Fingerprint(new byte[Fingerprint.LENGTH]), 5))
            .build()
            .toByteArray());

    assertThat(SendPeerList.parseFrom(sent.get(0)).getPeersList())
        .allSatisfy(
            peer -> {
              assertThat(peer.getFingerprint().isEmpty()).isTrue();
              assertThat(peer.getBundleSeq()).isZero();
            });
    Peer learned = context.getPeerList().getByAddress("192.0.2.3", 3);
    assertThat(learned.fingerprintV24).isNull();
    assertThat(learned.claimedFingerprintV24).isNull();
  }
}
