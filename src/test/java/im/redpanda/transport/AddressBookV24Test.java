package im.redpanda.transport;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.ServerContext;
import im.redpanda.crypto.identity.Fingerprint;
import im.redpanda.ops.Settings;
import java.net.InetAddress;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import org.junit.jupiter.api.Test;

/** The rules for the dialable addresses on protocol 24. */
class AddressBookV24Test {

  private static final String PUBLIC = "203.0.113.7";

  private static final int MAX = Settings.MAX_PEERLIST_SIZE;

  private final ServerContext context = ServerContext.buildDefaultServerContext();
  private final PeerList list = context.getPeerList();
  private final AtomicLong now = new AtomicLong(Duration.ofDays(1).toNanos());
  private final Set<Fingerprint> linked = new HashSet<>();
  private final AddressBookV24 book =
      new AddressBookV24(
          context, now::get, linked::contains, new NeighborsV24(now::get, () -> 0, 0));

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

  /** Fills the list with addresses the node has reached itself, each at an IP of its own. */
  private void fill(int upTo) {
    for (int i = 0; list.size() < upTo; i++) {
      reached("198.19." + i / 250 + "." + i % 250, 1000 + i, node(900));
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

    assertThat(list.size()).isEqualTo(AddressBookV24.NAMED_PER_SOURCE);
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
  void inAFullListASourceWithManyReachedAddressesGivesOneUp() {
    for (int i = 0; i < MAX; i++) {
      reached("198.51.100.1", 1000 + i, node(900));
    }

    // the inbound node has a link, so its claim does not give way to the named address
    linked.add(node(2));
    book.inbound(node(2), "192.0.2.2", 2);
    name(node(1), "192.0.2.1", 1);

    assertThat(list.getByAddress("192.0.2.1", 1)).isNotNull();
    assertThat(list.getByAddress("192.0.2.2", 2)).isNotNull();
    assertThat(list.size()).isEqualTo(MAX);
  }

  @Test
  void theSourceWithTheMostReachedAddressesGivesUpAndKeepsFour() {
    for (int i = 0; i < AddressBookV24.REACHED_KEPT_PER_SOURCE + 1; i++) {
      reached("198.51.100.1", 1 + i, node(900));
    }
    for (int i = 0; i < AddressBookV24.REACHED_KEPT_PER_SOURCE + 3; i++) {
      reached("2001:db8:0:1::" + (i + 1), 9, node(901));
    }
    fill(MAX);

    for (int i = 1; i <= 10; i++) {
      name(node(i), "192.0.2." + i, 77);
      Peer learned = list.getByAddress("192.0.2." + i, 77);
      // reached at once, so that it does not give way to the next one
      if (learned != null) {
        learned.authenticatedV24(node(i), now.get());
      }
      if (i == 1) {
        assertThat(list.snapshot()).filteredOn(peer -> peer.port == 9).hasSize(6);
      }
    }

    assertThat(list.snapshot())
        .filteredOn(peer -> peer.ip.equals("198.51.100.1"))
        .hasSize(AddressBookV24.REACHED_KEPT_PER_SOURCE);
    assertThat(list.snapshot())
        .filteredOn(peer -> peer.port == 9)
        .hasSize(AddressBookV24.REACHED_KEPT_PER_SOURCE);
    assertThat(list.snapshot()).filteredOn(peer -> peer.port == 77).hasSize(4);
    assertThat(list.size()).isEqualTo(MAX);
  }

  @Test
  void aReachedAddressThatBecomesAClaimCountsTowardsTheClaimsOfItsSource() {
    for (int n = 1; n <= AddressBookV24.CLAIMS_PER_SOURCE; n++) {
      linked.add(node(n));
      claim(n, "192.0.2.1", n);
    }
    name(node(50), "192.0.2.1", 50);
    Peer peer = list.getByAddress("192.0.2.1", 50);
    peer.authenticatedV24(node(50), now.get());
    now.addAndGet(Duration.ofHours(2).toNanos());

    claim(5, "192.0.2.1", 50);

    assertThat(peer.fingerprintV24).isEqualTo(node(50));
    assertThat(peer.claimedFingerprintV24).isNull();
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

    // a claim that has not answered is not passed on
    assertThat(book.shareable(PUBLIC, 200))
        .extracting(AddressBookV24.Address::port)
        .containsExactly(1);

    book.answered(node(2), "192.0.2.2", 2);

    assertThat(book.shareable(PUBLIC, 200))
        .extracting(AddressBookV24.Address::port)
        .containsExactlyInAnyOrder(1, 2);
    assertThat(book.shareable("10.0.0.1", 200))
        .extracting(AddressBookV24.Address::port)
        .containsExactlyInAnyOrder(1, 2, 5, 6);
    assertThat(book.shareable("10.0.0.1", 3)).hasSize(3);
  }

  private void claim(int n, String ip, int port) {
    book.inbound(node(n), ip, port);
  }

  private List<Integer> ports() {
    return list.snapshot().stream().map(peer -> peer.port).toList();
  }

  @Test
  void aSourceHasFourClaimedAddressesAtMostAndTheOldestWithoutALinkGivesWay() {
    linked.add(node(1));
    for (int n = 1; n <= 300; n++) {
      claim(n, "192.0.2.1", n);
    }

    assertThat(ports()).containsExactlyInAnyOrder(1, 298, 299, 300);

    for (int n = 298; n <= 300; n++) {
      linked.add(node(n));
    }
    claim(301, "192.0.2.1", 301);
    assertThat(ports()).containsExactlyInAnyOrder(1, 298, 299, 300);
  }

  @Test
  void theAddressesOfOneIpv6NetworkCountAsOneSource() {
    for (int n = 1; n <= 10; n++) {
      claim(n, "2001:db8:0:1::" + n, 9);
      name(node(100 + n), "2001:db8:0:2::" + n, 9);
    }
    assertThat(list.size())
        .isEqualTo(AddressBookV24.CLAIMS_PER_SOURCE + AddressBookV24.NAMED_PER_SOURCE);

    claim(11, "2001:db8:0:3::1", 9);
    name(node(111), "2001:db8:0:4::1", 9);
    assertThat(list.size())
        .isEqualTo(AddressBookV24.CLAIMS_PER_SOURCE + AddressBookV24.NAMED_PER_SOURCE + 2);
  }

  @Test
  void aNamedAddressThatIsClaimedCountsTowardsTheClaimsOfItsSource() {
    for (int n = 1; n <= AddressBookV24.CLAIMS_PER_SOURCE; n++) {
      linked.add(node(n));
      claim(n, "192.0.2.1", n);
    }
    name(node(50), "192.0.2.1", 50);

    claim(5, "192.0.2.1", 50);

    assertThat(list.getByAddress("192.0.2.1", 50).claimedFingerprintV24).isNull();
  }

  @Test
  void inAFullListTheOldestClaimWithoutALinkGivesWayFirst() {
    linked.add(node(1));
    for (int n = 1; n <= MAX; n++) {
      claim(n, "198.18." + n / 250 + "." + n % 250, n);
    }
    assertThat(list.size()).isEqualTo(MAX);

    claim(1000, "192.0.2.1", 1000);
    name(node(1001), "192.0.2.2", 1001);

    assertThat(ports()).hasSize(MAX).contains(1, 1000, 1001).doesNotContain(2, 3).contains(4);
  }

  @Test
  void aClaimWithALinkGivesWayToAnInboundNodeOnly() {
    for (int n = 1; n <= MAX; n++) {
      linked.add(node(n));
      claim(n, "198.18." + n / 250 + "." + n % 250, n);
    }

    name(node(1001), "192.0.2.2", 1001);
    assertThat(ports()).doesNotContain(1001).contains(1);

    claim(1000, "192.0.2.1", 1000);
    assertThat(ports()).hasSize(MAX).contains(1000, 2).doesNotContain(1);
  }

  @Test
  void servicePeersDoNotCountTowardsTheSizeOfTheList() {
    fill(MAX - 1);
    for (int i = 0; i < 5; i++) {
      list.add(new ServicePeerV24("192.0.2.9", node(2000 + i), reason -> {}));
    }

    name(node(1), "192.0.2.1", 1);

    assertThat(list.getByAddress("192.0.2.1", 1)).isNotNull();
  }

  @Test
  void addressesAreePassedOnShuffledWithReachedAndLinkedOnesFirst() {
    for (int n = 1; n <= 25; n++) {
      book.answered(node(n), "192.0.2." + n, n);
    }
    book.answered(node(30), "198.51.100.30", 30);
    Set<Integer> seen = new HashSet<>();
    for (int i = 0; i < 200; i++) {
      book.shareable(PUBLIC, 20).forEach(address -> seen.add(address.port()));
    }
    assertThat(seen).hasSize(26);

    book.answered(node(31), "198.51.100.31", 31);
    linked.add(node(31));
    reached("198.51.100.32", 32, node(32));
    for (int i = 0; i < 20; i++) {
      assertThat(book.shareable(PUBLIC, 2))
          .extracting(AddressBookV24.Address::port)
          .containsExactlyInAnyOrder(31, 32);
    }
  }

  @Test
  void aCurrentAuthenticationCountsMoreThanTheClaimOfAnotherNode() {
    Peer peer = reached("192.0.2.1", 1, node(1));

    claim(2, "192.0.2.1", 1);
    assertThat(book.shareable(PUBLIC, 9))
        .extracting(AddressBookV24.Address::node)
        .containsExactly(node(1));

    now.addAndGet(Duration.ofHours(2).toNanos());
    claim(1, "192.0.2.1", 1);
    assertThat(peer.fingerprintV24).isEqualTo(node(1));

    claim(2, "192.0.2.1", 1);
    assertThat(peer.fingerprintV24).isNull();
    assertThat(book.shareable(PUBLIC, 9))
        .extracting(AddressBookV24.Address::node)
        .containsExactly(node(2));
  }

  @Test
  void anOwnAddressIsForgottenAfterADay() {
    book.ownAddress("192.0.2.1", 9);
    now.addAndGet(AddressBookV24.OWN_FOR.toNanos() - 1);
    assertThat(book.isOwn("192.0.2.1", 9)).isTrue();

    now.addAndGet(1);
    name(node(1), "192.0.2.1", 9);

    assertThat(list.size()).isOne();
  }

  private static InetAddress ip(String ip) {
    return AddressBookV24.parse(ip).orElseThrow();
  }

  @Test
  void nodesWithoutAnAddressAreFourPerSourceAndBoundedInAll() {
    for (int n = 1; n <= 6; n++) {
      book.unanswered(node(n), ip("192.0.2.1"));
    }
    book.unanswered(node(7), ip("2001:db8:0:1::1"));
    for (int n = 8; n <= 11; n++) {
      book.unanswered(node(n), ip("2001:db8:0:1::" + n));
    }

    assertThat(book.nameless())
        .containsExactlyInAnyOrder(
            node(3), node(4), node(5), node(6), node(8), node(9), node(10), node(11));

    for (int n = 100; n < 100 + AddressBookV24.NAMELESS_MAX; n++) {
      book.unanswered(node(n), ip("198.18." + n / 250 + "." + n % 250));
    }
    assertThat(book.nameless()).hasSize(AddressBookV24.NAMELESS_MAX).doesNotContain(node(11));
  }

  @Test
  void aNodeWithADialableAddressIsNotNamedWithoutOne() {
    reached("192.0.2.1", 1, node(1));
    book.answered(node(2), "192.0.2.2", 2);
    claim(3, "192.0.2.3", 3);
    for (int n = 1; n <= 3; n++) {
      book.unanswered(node(n), ip("192.0.2." + n));
    }

    assertThat(book.nameless()).containsExactly(node(3));
  }

  @Test
  void theAddressesOfANodeThatListensNowhereAreDropped() {
    reached("192.0.2.1", 1, node(1));
    book.answered(node(1), "192.0.2.2", 2);
    reached("192.0.2.3", 3, node(3));

    claim(4, "192.0.2.4", 4);

    book.listensNowhere(node(1), ip("192.0.2.2"));
    book.listensNowhere(node(4), ip("192.0.2.4"));

    // the one that has answered stays, without a claimant
    assertThat(ports()).containsExactlyInAnyOrder(2, 3);
    assertThat(list.getByAddress("192.0.2.2", 2).claimedFingerprintV24).isNull();
    assertThat(book.nameless()).containsExactlyInAnyOrder(node(1), node(4));
  }

  @Test
  void toANodeHalfOfTheChosenAreTheNearestAndTheRestInTheirOrder() {
    List<Fingerprint> candidates =
        List.of(node(0x900), node(0x800), node(0x700), node(0x102), node(0x100), node(0x101));

    assertThat(AddressBookV24.choose(candidates, 4, node(0x100), Function.identity()))
        // not the node itself among the nearest
        .containsExactly(node(0x101), node(0x102), node(0x900), node(0x800));
    assertThat(AddressBookV24.choose(candidates, 4, null, Function.identity()))
        .containsExactlyElementsOf(candidates.subList(0, 4));
  }

  @Test
  void aLinkedNodeStaysWhenItsSourceOrTheStoreIsFull() {
    linked.add(node(1));
    for (int n = 1; n <= AddressBookV24.NAMELESS_PER_SOURCE + 1; n++) {
      book.unanswered(node(n), ip("192.0.2.1"));
    }
    assertThat(book.nameless()).contains(node(1)).doesNotContain(node(2));

    for (int n = 100; n < 100 + AddressBookV24.NAMELESS_MAX; n++) {
      book.unanswered(node(n), ip("198.18." + n / 250 + "." + n % 250));
    }
    assertThat(book.nameless()).hasSize(AddressBookV24.NAMELESS_MAX).contains(node(1));
  }

  @Test
  void whenFullTheNetworkWithTheMostEntriesGivesUpOne() {
    book.unanswered(node(1), ip("192.0.2.1"));

    for (int n = 0; n < 2 * AddressBookV24.NAMELESS_MAX; n++) {
      book.unanswered(node(100 + n), ip("2001:db8:0:" + Integer.toHexString(n / 4) + "::1"));
    }

    assertThat(book.nameless()).hasSize(AddressBookV24.NAMELESS_MAX).contains(node(1));
  }

  @Test
  void aNodeThatListensNowhereLeavesTheAddressOfAnotherNode() {
    Peer peer = reached("192.0.2.1", 1, node(1));
    book.restored("192.0.2.2", 2, node(1));
    claim(2, "192.0.2.1", 1);
    claim(2, "192.0.2.2", 2);

    book.listensNowhere(node(2), ip("192.0.2.1"));

    assertThat(ports()).containsExactlyInAnyOrder(1, 2);
    assertThat(peer.claimedFingerprintV24).isNull();
    assertThat(list.getByAddress("192.0.2.2", 2).claimedFingerprintV24).isNull();
  }

  @Test
  void aRestoredAddressDoesNotKeepANodeFromBeingNamed() {
    book.restored("192.0.2.1", 1, node(1));

    book.unanswered(node(1), ip("192.0.2.1"));

    assertThat(book.nameless()).containsExactly(node(1));
  }

  @Test
  void anAddressThatHasAnsweredStaysWhenItsLastClaimantLeavesIt() {
    book.answered(node(1), "192.0.2.1", 1);
    claim(2, "192.0.2.1", 1);

    book.listensNowhere(node(2), ip("192.0.2.1"));

    assertThat(ports()).containsExactly(1);
    Peer peer = list.getByAddress("192.0.2.1", 1);
    assertThat(peer.claimedFingerprintV24).isNull();

    claim(3, "192.0.2.1", 1);
    claim(3, "192.0.2.1", 2);

    assertThat(ports()).containsExactlyInAnyOrder(1, 2);
    assertThat(peer.claimedFingerprintV24).isNull();
  }

  @Test
  void aHintGoesWhenTheAddressIsClaimedOrReached() {
    name(node(9), "192.0.2.1", 1);
    name(node(9), "192.0.2.2", 2);
    Peer claimed = list.getByAddress("192.0.2.1", 1);
    Peer reached = list.getByAddress("192.0.2.2", 2);
    claimed.hintedV24(node(1));
    reached.hintedV24(node(2));

    claim(3, "192.0.2.1", 1);
    reached.authenticatedV24(node(4), now.get());

    assertThat(claimed.hintedFingerprintV24).isNull();
    assertThat(reached.hintedFingerprintV24).isNull();
  }
}
