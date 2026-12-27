package im.redpanda.transport;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.ServerContext;
import im.redpanda.crypto.identity.Fingerprint;
import im.redpanda.ops.Settings;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

/** The rules for the dialable addresses on protocol 24. */
class AddressBookV24Test {

  private static final String PUBLIC = "203.0.113.7";

  private final ServerContext context = ServerContext.buildDefaultServerContext();
  private final PeerList list = context.getPeerList();
  private final AtomicLong now = new AtomicLong(Duration.ofDays(1).toNanos());
  private final AddressBookV24 book = new AddressBookV24(context, now::get);

  private static Fingerprint node(int n) {
    byte[] bytes = new byte[Fingerprint.LENGTH];
    bytes[0] = (byte) (n >> 8);
    bytes[1] = (byte) n;
    return new Fingerprint(bytes);
  }

  private void name(Fingerprint sender, String ip, int port) {
    book.named(sender, PUBLIC, ip, port);
  }

  private Peer reached(String ip, int port, Fingerprint node) {
    Peer peer = new Peer(ip, port);
    peer.authenticatedV24(node, now.get());
    list.add(peer);
    return peer;
  }

  /** Fills the list with addresses the node has reached itself. */
  private void fill(int upTo) {
    for (int i = 0; list.size() < upTo; i++) {
      reached("198.51.100.1", 1000 + i, node(900));
    }
  }

  @Test
  void anotherSpellingOfALocalAddressIsTakenFromALocalSenderOnly() {
    for (String local :
        List.of(
            "::ffff:7f00:1",
            "0:0:0:0:0:ffff:127.0.0.1",
            "0::1",
            "::0:1",
            "::ffff:c0a8:101",
            "::ffff:0a00:0001",
            "[::1]",
            "::ffff:6440:1")) {
      name(node(1), local, 4000);
    }
    assertThat(list.size()).isZero();

    book.named(node(1), "192.168.1.5", "::ffff:c0a8:101", 4000);
    assertThat(list.getByAddress("192.168.1.1", 4000)).isNotNull();
  }

  @Test
  void theSpellingsOfOneAddressGiveOneEntry() {
    for (String spelling :
        List.of(
            "2001:db8::1",
            "2001:db8:0::1",
            "2001:0db8::1",
            "2001:DB8::1",
            "2001:db8::0:1",
            "[2001:db8::0001]")) {
      name(node(1), spelling, 9);
    }

    assertThat(list.size()).isOne();
    assertThat(list.getByAddress("2001:db8:0:0:0:0:0:1", 9)).isNotNull();
  }

  @Test
  void onlyLiteralsAreRead() {
    for (String no :
        List.of("example.org", "localhost", "cafe", "1.2.3", "::g", "1:2", "fe80::1%eth0")) {
      name(node(1), no, 9);
    }

    assertThat(list.size()).isZero();
  }

  @Test
  void aSeedIsStoredInTheSameFormOnProtocol24Only() {
    String[] seeds = {"[2001:db8::1]:9"};
    OutboundHandler.addKnownNodes(list, seeds, host -> host, true);
    name(node(1), "2001:0db8:0::1", 9);
    assertThat(list.size()).isOne();

    PeerList old = ServerContext.buildDefaultServerContext().getPeerList();
    OutboundHandler.addKnownNodes(old, seeds, host -> host, false);
    assertThat(old.snapshot()).extracting(peer -> peer.ip).containsExactly("2001:db8::1");
  }

  @Test
  void aSenderHasTwentyMerelyNamedAddressesAtMost() {
    for (int i = 0; i < 100; i++) {
      name(node(1), "192.0.2." + i, 9);
    }
    assertThat(list.size()).isEqualTo(AddressBookV24.NAMED_PER_SENDER);

    // one that has been reached is no longer merely named
    list.snapshot().getFirst().authenticatedV24(node(2), now.get());
    name(node(1), "192.0.2.200", 9);
    name(node(1), "192.0.2.201", 9);
    assertThat(list.size()).isEqualTo(AddressBookV24.NAMED_PER_SENDER + 1);
    name(node(2), "192.0.2.201", 9);
    assertThat(list.size()).isEqualTo(AddressBookV24.NAMED_PER_SENDER + 2);
  }

  @Test
  void anIpHasFourMerelyNamedAddressesAtMost() {
    for (int i = 0; i < 10; i++) {
      name(node(i), "192.0.2.1", 1000 + i);
    }

    assertThat(list.size()).isEqualTo(AddressBookV24.NAMED_PER_IP);
  }

  @Test
  void inAFullListTheNeverReachedOfTheLargestSenderGiveWayFirst() {
    name(node(1), "192.0.2.1", 1);
    for (int i = 0; i < 5; i++) {
      name(node(2), "192.0.2." + (10 + i), 1);
    }
    fill(Settings.MAX_PEERLIST_SIZE);

    name(node(3), "192.0.2.100", 1);

    assertThat(list.getByAddress("192.0.2.100", 1)).isNotNull();
    assertThat(list.getByAddress("192.0.2.1", 1)).isNotNull();
    assertThat(list.snapshot()).filteredOn(peer -> node(2).equals(peer.namedByV24)).hasSize(4);
    assertThat(list.size()).isEqualTo(Settings.MAX_PEERLIST_SIZE);
  }

  @Test
  void anInboundNodeDisplacesANamedAddress() {
    name(node(1), "192.0.2.1", 1);
    fill(Settings.MAX_PEERLIST_SIZE);

    book.inbound(node(2), "192.0.2.2", 2);

    assertThat(list.getByAddress("192.0.2.2", 2).claimedFingerprintV24).isEqualTo(node(2));
    assertThat(list.getByAddress("192.0.2.1", 1)).isNull();
  }

  @Test
  void aReachedAddressGivesWayToNoClaimedOne() {
    fill(Settings.MAX_PEERLIST_SIZE);
    // three addresses of one node, and one whose dials fail shortly after a link
    Peer linked = list.snapshot().getFirst();
    linked.retries = 5;
    linked.linkedV24(now.get());

    name(node(1), "192.0.2.1", 1);
    book.inbound(node(900), "192.0.2.2", 2);

    assertThat(list.getByAddress("192.0.2.1", 1)).isNull();
    assertThat(list.getByAddress("192.0.2.2", 2)).isNull();
    assertThat(list.snapshot()).contains(linked);
  }

  @Test
  void anAddressThatIsBeingDialledDoesNotGiveWay() {
    name(node(1), "192.0.2.1", 1);
    Peer dialled = list.getByAddress("192.0.2.1", 1);
    assertThat(OutboundHandler.claimForDial(dialled)).isTrue();
    fill(Settings.MAX_PEERLIST_SIZE);
    dialled.retries = 5;

    name(node(2), "192.0.2.2", 2);

    assertThat(list.getByAddress("192.0.2.2", 2)).isNull();
    assertThat(list.snapshot()).contains(dialled);
  }

  @Test
  void anAddressThatHasGivenWayIsNotDialledAnyMore() {
    name(node(1), "192.0.2.1", 1);
    Peer gone = list.getByAddress("192.0.2.1", 1);
    fill(Settings.MAX_PEERLIST_SIZE);

    book.inbound(node(2), "192.0.2.2", 2);

    // a pass over the list that still holds it
    assertThat(OutboundHandler.claimForDial(gone)).isFalse();
  }

  @Test
  void anInboundNodeKeepsOneClaimedAddressThatWasNeverReached() {
    for (int port = 1; port <= 50; port++) {
      book.inbound(node(1), "192.0.2.1", port);
    }

    assertThat(list.snapshot()).extracting(peer -> peer.port).containsExactly(50);
  }

  @Test
  void anOwnAddressIsNotTakenAgain() {
    book.ownAddress("2001:db8::1", 9);

    name(node(1), "2001:db8:0::1", 9);
    book.inbound(node(2), "2001:db8::1", 9);

    assertThat(list.size()).isZero();
  }

  @Test
  void reachedAddressesAndThoseOfInboundNodesArePassedOn() {
    reached("192.0.2.1", 1, node(1));
    book.inbound(node(2), "192.0.2.2", 2);
    name(node(3), "192.0.2.3", 3);
    list.add(new Peer("192.0.2.4", 4));
    reached("127.0.0.1", 5, node(5));
    reached("192.168.1.1", 6, node(6));

    assertThat(book.shareable(PUBLIC, 200))
        .extracting(AddressBookV24.Address::port)
        .containsExactly(1, 2);
    assertThat(book.shareable("10.0.0.1", 200))
        .extracting(AddressBookV24.Address::port)
        .containsExactly(1, 2, 5, 6);
    assertThat(book.shareable("10.0.0.1", 3)).hasSize(3);
  }
}
