package im.redpanda.transport;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.ServerContext;
import im.redpanda.crypto.identity.Fingerprint;
import im.redpanda.crypto.identity.TestSpeakers;
import im.redpanda.ops.Settings;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** Which addresses a node on protocol 24 dials and which links it closes. */
class NeighborsV24Test {

  private final int maxPeerListSize = Settings.MAX_PEERLIST_SIZE;
  private final AtomicLong nanos = new AtomicLong(Duration.ofDays(1).toNanos());
  private final AtomicLong hours = new AtomicLong(1000);
  private final NeighborsV24 neighbors = new NeighborsV24(nanos::get, hours::get, 1);
  private final Fingerprint own = node(0);

  @AfterEach
  void tearDown() {
    Settings.MAX_PEERLIST_SIZE = maxPeerListSize;
  }

  private List<Peer> choose(Fingerprint self, List<Peer> peers, Map<Fingerprint, String> linked) {
    return neighbors.choose(self, peers, linked, NeighborsV24.FEW_OWN_LINKS);
  }

  /** The greater the number, the farther from {@link #own}. */
  private static Fingerprint node(int n) {
    byte[] bytes = new byte[Fingerprint.LENGTH];
    bytes[0] = (byte) (n >> 8);
    bytes[1] = (byte) n;
    return new Fingerprint(bytes);
  }

  private static String ip(int n) {
    return "198.51." + n / 200 + "." + (n % 200 + 1);
  }

  private static Peer found(int n) {
    Peer peer = new Peer(ip(n), 4000);
    peer.authenticatedV24(node(n), 0);
    return peer;
  }

  private static Peer named(int n) {
    Peer peer = new Peer(ip(n), 4000);
    peer.namedByV24 = node(999);
    peer.hintedV24(node(n));
    return peer;
  }

  private static Map<Fingerprint, String> linked(int from, int to) {
    Map<Fingerprint, String> linked = new HashMap<>();
    for (int n = from; n <= to; n++) {
      linked.put(node(n), "192.0.2." + n % 250);
    }
    return linked;
  }

  @Test
  void aSmallMeshInOneRangeStaysWantedWhateverIsNamedBesidesIt() {
    List<Peer> peers = new ArrayList<>();
    for (int n = 1; n <= 4; n++) {
      Peer peer = new Peer("203.0.113." + n, 4000);
      peer.authenticatedV24(node(500 + n), 0);
      peers.add(peer);
    }
    for (int n = 1; n <= 60; n++) {
      peers.add(named(n));
    }

    List<Peer> dial = choose(own, peers, Map.of());

    assertThat(dial).containsAll(peers);
    for (int n = 1; n <= 4; n++) {
      assertThat(neighbors.wanted(node(500 + n))).isTrue();
    }
  }

  @Test
  void theNearOfManyKnownAddressesAreDialledFirst() {
    List<Peer> peers = new ArrayList<>();
    for (int n = 30; n >= 1; n--) {
      peers.add(named(n));
    }

    List<Peer> dial = choose(own, peers, Map.of());

    assertThat(dial.subList(0, 10))
        .extracting(Peer::getIp)
        .containsExactly(ip(1), ip(2), ip(3), ip(4), ip(5), ip(6), ip(7), ip(8), ip(9), ip(10));
  }

  @Test
  void anOwnLinkIsClosedOnlyAfterItsNodeWasUnwantedForTenMinutesAndOneAtATime() {
    // far ones which all share one halving with two more wanted than there is room for
    Map<Fingerprint, String> linked = linked(256, 300);
    choose(own, List.of(), linked);
    Set<Fingerprint> dialled = linked.keySet();
    long unwanted = dialled.stream().filter(node -> !neighbors.wanted(node)).count();
    assertThat(unwanted).isGreaterThan(1);

    assertThat(neighbors.toClose(dialled)).isEmpty();
    nanos.addAndGet(Duration.ofMinutes(10).toNanos() - 1);
    assertThat(neighbors.toClose(dialled)).isEmpty();
    nanos.addAndGet(1);

    Fingerprint first = neighbors.toClose(dialled).orElseThrow();
    assertThat(neighbors.wanted(first)).isFalse();
    linked.remove(first);
    assertThat(neighbors.toClose(linked.keySet())).isPresent().get().isNotEqualTo(first);
  }

  @Test
  void namedNodesAddAddressesToDialAndTakeNoPlaceFromLinkedOnes() {
    Map<Fingerprint, String> linked = linked(256, 285);
    choose(own, List.of(), linked);
    List<Fingerprint> before = linked.keySet().stream().filter(neighbors::wanted).toList();
    List<Peer> peers = new ArrayList<>();
    for (int n = 1; n <= 20; n++) {
      peers.add(named(n));
    }

    List<Peer> dial = choose(own, peers, linked);

    assertThat(linked.keySet().stream().filter(neighbors::wanted).toList())
        .containsExactlyInAnyOrderElementsOf(before);
    assertThat(neighbors.wanted(node(1))).isFalse();
    assertThat(dial).contains(peers.get(0));
  }

  @Test
  void aNameWithTheIdOfALinkedNodeDoesNotTakeItsPlace() {
    Map<Fingerprint, String> linked = linked(256, 285);
    Peer peer = named(1);
    byte[] sameId = node(256).bytes().clone();
    sameId[Fingerprint.LENGTH - 1] = 1;
    peer.hintedFingerprintV24 = new Fingerprint(sameId);

    choose(own, List.of(peer), linked);

    assertThat(neighbors.wanted(node(256))).isTrue();
  }

  @Test
  void nothingIsClosedWithNoMoreLinksThanASmallMeshHas() {
    Map<Fingerprint, String> linked = linked(256, 275);
    List<Peer> peers = new ArrayList<>();
    for (int n = 1; n <= 30; n++) {
      peers.add(found(n));
    }
    choose(own, peers, linked);
    assertThat(linked.keySet()).anyMatch(node -> !neighbors.wanted(node));

    neighbors.toClose(linked.keySet());
    nanos.addAndGet(Duration.ofMinutes(20).toNanos());

    assertThat(neighbors.toClose(linked.keySet())).isEmpty();
  }

  /** 25 found nodes, linked, and 30 named ones farther out. */
  private List<Peer> dialWithManyLinks(int ownLinks) {
    List<Peer> peers = new ArrayList<>();
    for (int n = 1; n <= 30; n++) {
      peers.add(named(2000 + n));
    }
    return neighbors.choose(own, peers, linked(256, 280), ownLinks).stream()
        .filter(peer -> !neighbors.wanted(peer.hintedFingerprintV24))
        .toList();
  }

  @Test
  void withManyLinksOneFurtherAddressAMinuteIsDialled() {
    // with few own links, all that are left
    int all = dialWithManyLinks(NeighborsV24.FEW_OWN_LINKS - 1).size();
    int toReach = dialWithManyLinks(NeighborsV24.FEW_OWN_LINKS).size() - 1;
    assertThat(all).isGreaterThan(toReach + 1);

    assertThat(dialWithManyLinks(NeighborsV24.FEW_OWN_LINKS)).hasSize(toReach);
    nanos.addAndGet(Duration.ofMinutes(1).toNanos() - 1);
    assertThat(dialWithManyLinks(NeighborsV24.FEW_OWN_LINKS)).hasSize(toReach);
    nanos.addAndGet(1);
    assertThat(dialWithManyLinks(NeighborsV24.FEW_OWN_LINKS)).hasSize(toReach + 1);
  }

  @Test
  void aNodeTheLastChoiceHasNotSeenIsNotExpendable() {
    choose(own, List.of(), linked(256, 285));

    assertThat(neighbors.expendable(node(5000))).isFalse();
  }

  /** Lets the minutes pass, one choice each, and returns every address offered. */
  private Set<Peer> offeredWithin(int minutes, List<Peer> peers, Map<Fingerprint, String> linked) {
    Set<Peer> offered = new HashSet<>();
    for (int minute = 0; minute < minutes; minute++) {
      offered.addAll(choose(own, peers, linked));
      nanos.addAndGet(Duration.ofMinutes(1).toNanos());
    }
    return offered;
  }

  /** A found node at an address in the range of the linked ones, which gives it no preference. */
  private static Peer inTheSameRange(int n) {
    Peer peer = found(n);
    peer.ip = "192.0.2." + (200 + n % 50);
    return peer;
  }

  /** 38 linked nodes, two of them in the halving of the numbers from 2048 on. */
  private static Map<Fingerprint, String> manyLinked() {
    Map<Fingerprint, String> linked = linked(256, 285);
    linked.putAll(linked(600, 605));
    linked.putAll(linked(3500, 3501));
    return linked;
  }

  @Test
  void theAddressOfAFoundNodeThatIsNotWantedIsOfferedInTime() {
    List<Peer> peers = new ArrayList<>();
    for (int n = 1; n <= 5; n++) {
      peers.add(inTheSameRange(3000 + n));
    }
    Map<Fingerprint, String> linked = manyLinked();

    assertThat(offeredWithin(200, peers, linked)).containsAll(peers);
    assertThat(peers).noneMatch(peer -> neighbors.wanted(peer.fingerprintV24));
  }

  @Test
  void aSeedStillInTheListIsDialledAgain() {
    ServerContext context = ServerContext.buildDefaultServerContext();
    PeerList list = context.getPeerList();
    Peer seed = inTheSameRange(3000);
    list.add(seed);
    Map<Fingerprint, String> linked = manyLinked();

    OutboundHandler.addKnownNodes(
        list, new String[] {seed.getIp() + ":" + seed.getPort()}, OutboundHandler.DNS, true);

    assertThat(list.snapshot()).containsExactly(seed);
    assertThat(offeredWithin(1, list.snapshot(), linked)).contains(seed);
    assertThat(neighbors.wanted(seed.fingerprintV24)).isFalse();
  }

  @Test
  void bothOfTwoNamedNodesWithOneIdAreDialled() {
    Peer one = named(1);
    Peer other = named(2);
    byte[] sameId = node(1).bytes().clone();
    sameId[Fingerprint.LENGTH - 1] = 1;
    other.hintedFingerprintV24 = new Fingerprint(sameId);

    Map<Fingerprint, String> linked = linked(256, 285);
    choose(own, List.of(one, other), linked);
    // within the same minute, so that nothing is offered for its turn only
    List<Peer> dial = choose(own, List.of(one, other), linked);

    // both are nodes to reach
    assertThat(dial).containsExactlyInAnyOrder(one, other);
  }

  @Test
  void aUsedUpAddressThatOnlyNamesANodeCostsItNoTrust() {
    Fingerprint subject = node(1000);
    Map<Fingerprint, String> linked = manyLinked();
    Set<Fingerprint> first = new HashSet<>(linked.keySet());
    first.add(subject);
    for (int hour = 0; hour < 2; hour++) {
      neighbors.tick(() -> first);
      anHourPasses();
    }
    Peer own1 = inTheSameRange(1000);
    own1.retries = 1;
    Peer usedUp = named(1000);
    usedUp.ip = ip(5000);
    usedUp.retries = 11;
    choose(own, List.of(own1, usedUp), linked);
    assertThat(neighbors.wanted(subject)).isFalse();

    for (int hour = 0; hour < 20; hour++) {
      neighbors.tick(() -> linked.keySet());
      anHourPasses();
    }

    // with its record still good it takes a near place among farther ones
    choose(own, List.of(own1), linked(2000, 2029));
    assertThat(neighbors.wanted(subject)).isTrue();
  }

  private void anHourPasses() {
    hours.incrementAndGet();
    nanos.addAndGet(Duration.ofHours(1).toNanos());
  }

  @Test
  void aFullListOfFoundNodesTakesANewNamedOne() {
    Settings.MAX_PEERLIST_SIZE = 40;
    ServerContext context = ServerContext.buildDefaultServerContext();
    PeerList list = context.getPeerList();
    AddressBookV24 book = new AddressBookV24(context, nanos::get, node -> false, neighbors);
    for (int n = 1; n <= 40; n++) {
      Peer peer = new Peer(ip(n * 300), 4000);
      peer.authenticatedV24(node(256 + n), 0);
      list.add(peer);
    }
    choose(own, list.snapshot(), linked(1000, 1024));

    book.named(node(950), "203.0.113.1", "203.0.113.9", 4000);

    assertThat(list.getByAddress("203.0.113.9", 4000)).isNotNull();
    assertThat(list.snapshot())
        .hasSize(40)
        .filteredOn(peer -> peer.fingerprintV24 != null)
        .allMatch(
            peer -> AddressBookV24.nearestTo(own).compare(peer.fingerprintV24, node(296)) < 0);
  }

  @Test
  void anAddressWithoutRetriesLeftIsNoCandidate() {
    Peer dead = found(1);
    dead.retries = 11;
    Peer alive = found(2);

    List<Peer> dial = choose(own, List.of(dead, alive), Map.of());

    assertThat(neighbors.wanted(node(1))).isFalse();
    assertThat(neighbors.wanted(node(2))).isTrue();
    assertThat(dial).containsExactly(alive, dead);
  }

  @Test
  void aNodeWithoutAnAddressIsACandidateOnlyWhileLinked() {
    choose(own, List.of(), linked(7, 7));
    assertThat(neighbors.wanted(node(7))).isTrue();

    choose(own, List.of(), Map.of());
    assertThat(neighbors.wanted(node(7))).isFalse();
  }

  @Test
  void aNodeLinkedForFourteenDaysIsProven() {
    for (int hour = 0; hour < 14 * 24; hour++) {
      assertThat(neighbors.proven(node(1))).isFalse();
      neighbors.tick(() -> Set.of(node(1)));
      // a call within the hour books nothing
      neighbors.tick(() -> Set.of(node(1)));
      hours.incrementAndGet();
      nanos.addAndGet(Duration.ofHours(1).toNanos());
    }

    assertThat(neighbors.proven(node(1))).isTrue();
    choose(own, List.of(), Map.of());
    assertThat(neighbors.expendable(node(1))).isFalse();
  }

  @Test
  void aFullAddressListTakesTheNewOneForTheFarthestUnwantedOne() {
    Settings.MAX_PEERLIST_SIZE = 60;
    ServerContext context = ServerContext.buildDefaultServerContext();
    PeerList list = context.getPeerList();
    AddressBookV24 book = new AddressBookV24(context, nanos::get, node -> false, neighbors);
    for (int n = 1; n <= 60; n++) {
      Peer peer = named(256 + n);
      peer.namedByV24 = node(900 + n % 3);
      list.add(peer);
    }
    choose(own, list.snapshot(), linked(1000, 1024));
    List<Peer> before = list.snapshot();

    book.named(node(950), "203.0.113.1", "203.0.113.9", 4000);

    assertThat(list.getByAddress("203.0.113.9", 4000)).isNotNull();
    List<Peer> dropped = before.stream().filter(peer -> !list.snapshot().contains(peer)).toList();
    assertThat(dropped).hasSize(1);
    // the farthest one of its sender
    assertThat(before)
        .filteredOn(peer -> peer.namedByV24.equals(dropped.get(0).namedByV24))
        .allMatch(
            peer ->
                AddressBookV24.nearestTo(own)
                        .compare(peer.hintedFingerprintV24, dropped.get(0).hintedFingerprintV24)
                    <= 0);
  }

  @Test
  void aFullAddressListTakesFromTheSenderWithTheMost() {
    Settings.MAX_PEERLIST_SIZE = 43;
    ServerContext context = ServerContext.buildDefaultServerContext();
    PeerList list = context.getPeerList();
    AddressBookV24 book = new AddressBookV24(context, nanos::get, node -> false, neighbors);
    List<Peer> few = new ArrayList<>();
    for (int n = 1; n <= 43; n++) {
      Peer peer = named(n <= 3 ? 3000 + n : 256 + n);
      peer.namedByV24 = node(n <= 3 ? 900 : 901 + n % 2);
      list.add(peer);
      if (n <= 3) {
        few.add(peer);
      }
    }
    choose(own, list.snapshot(), linked(1000, 1024));

    book.named(node(950), "203.0.113.1", "203.0.113.9", 4000);

    assertThat(list.getByAddress("203.0.113.9", 4000)).isNotNull();
    assertThat(list.snapshot()).hasSize(43).containsAll(few);
  }

  @Test
  void namesLeaveThreeQuartersOfAFullListToFoundNodes() {
    ServerContext context = ServerContext.buildDefaultServerContext();
    PeerList list = context.getPeerList();
    AddressBookV24 book = new AddressBookV24(context, nanos::get, node -> false, neighbors);
    for (int n = 1; n <= Settings.MAX_PEERLIST_SIZE; n++) {
      Peer peer = new Peer(ip(n * 7), 4000);
      peer.authenticatedV24(node(256 + n), 0);
      list.add(peer);
    }
    choose(own, list.snapshot(), linked(1000, 1024));

    for (int sender = 0; sender < 20; sender++) {
      for (int i = 0; i < 20; i++) {
        String address = "203." + sender + "." + i + ".9";
        book.named(node(5000 + sender), "203.0.113.1", address, 4000);
      }
    }

    assertThat(list.snapshot())
        .filteredOn(peer -> peer.fingerprintV24 != null)
        .hasSizeGreaterThanOrEqualTo(Settings.MAX_PEERLIST_SIZE * 3 / 4);
  }

  @Test
  void everySecondRequestForPeersGoesToANearNeighbour() {
    ServerContext context = ServerContext.buildDefaultServerContext();
    context.setProtocol24(true);
    TestSpeakers.Node self = new TestSpeakers().node();
    context.setOwnIdentity(self.identity());
    Fingerprint mine = self.identity().speaker().orElseThrow().fingerprint();
    List<Fingerprint> nodes = new ArrayList<>();
    List<Fingerprint> asked = new ArrayList<>();
    for (int n = 1; n <= 40; n++) {
      Fingerprint fingerprint = node(n * 1000);
      nodes.add(fingerprint);
      context
          .getPeerList()
          .add(
              new Peer(ip(n), 4000) {
                @Override
                public Fingerprint fingerprintOfNodeV24() {
                  return fingerprint;
                }

                @Override
                public boolean isConnected() {
                  return true;
                }

                @Override
                public boolean enqueueCommand(byte command) {
                  return asked.add(fingerprint);
                }
              });
    }
    RequestPeerListJob job = new RequestPeerListJob(context);

    for (int i = 0; i < 40; i++) {
      job.work();
    }

    List<Fingerprint> near =
        nodes.stream().sorted(AddressBookV24.nearestTo(mine)).limit(5).toList();
    for (int i = 0; i < 40; i += 2) {
      assertThat(near).contains(asked.get(i));
    }
    // the others go to any node
    assertThat(asked).hasSize(40).anyMatch(node -> !near.contains(node));
  }
}
