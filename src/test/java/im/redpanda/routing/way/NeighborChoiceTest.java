package im.redpanda.routing.way;

import static im.redpanda.routing.way.TestIds.id;
import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.identity.KademliaId;
import im.redpanda.routing.way.NeighborChoice.Candidate;
import im.redpanda.routing.way.NeighborChoice.Place;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import org.junit.jupiter.api.Test;

class NeighborChoiceTest {

  private final KademliaId own = id(0);
  private final List<Candidate> known = new ArrayList<>();

  private void add(int first, boolean proven, long day, int range) {
    known.add(new Candidate(id(first), proven, proven, proven, day, range, false));
  }

  private Map<KademliaId, Place> choose(Set<KademliaId> held) {
    return NeighborChoice.choose(own, known, held, new Random(1));
  }

  @Test
  void aSmallNetIsWantedWhole() {
    for (int i = 1; i <= NeighborChoice.SMALL_NET; i++) {
      add(i, false, 0, 7);
    }
    assertThat(choose(Set.of())).hasSize(20).containsValue(Place.ALL);
  }

  @Test
  void threeQuartersOfTheNearPlacesGoToProvenNodes() {
    // 1..30 are near and new, 100..114 farther and proven
    for (int i = 1; i <= 30; i++) {
      add(i, false, 9, 0);
    }
    for (int i = 100; i < 115; i++) {
      add(i, true, 0, 0);
    }
    Map<KademliaId, Place> wanted = choose(Set.of());
    for (int i = 100; i < 115; i++) {
      assertThat(wanted.get(id(i))).isEqualTo(Place.NEAR_PROVEN);
    }
    for (int i = 1; i <= 5; i++) {
      assertThat(wanted.get(id(i))).isEqualTo(Place.NEAR_OTHER);
    }
  }

  @Test
  void aReliableHolderStaysWhenNearerProvenNodesCome() {
    for (int i = 1; i <= 20; i++) {
      add(i, true, 5, 0);
    }
    add(200, true, 1, 0);
    assertThat(choose(Set.of(id(200))).get(id(200))).isEqualTo(Place.KEPT);
    assertThat(choose(Set.of()).get(id(200))).isNotEqualTo(Place.KEPT);
  }

  @Test
  void theLongestKnownStandInWhileFewAreProven() {
    for (int i = 1; i <= 40; i++) {
      add(i, false, 9, 0);
    }
    add(90, false, 2, 0);
    assertThat(choose(Set.of()).get(id(90))).isEqualTo(Place.NEAR_OTHER);
  }

  @Test
  void oneAddressRangeGetsTwoUnprovenNearPlaces() {
    for (int i = 64; i < 90; i++) {
      add(i, false, 0, 7);
    }
    for (int i = 128; i < 160; i++) {
      add(i, false, 1, 0);
    }
    long near =
        choose(Set.of()).entrySet().stream()
            .filter(e -> e.getValue() == Place.NEAR_OTHER)
            .filter(e -> (e.getKey().getBytes()[0] & 0xff) < 128)
            .count();
    assertThat(near).isEqualTo(NeighborChoice.PER_RANGE);
  }

  @Test
  void anUnreliableRecordGetsNoNearPlace() {
    for (int i = 2; i <= 40; i++) {
      add(i, false, 9, 0);
    }
    known.add(new Candidate(id(1), false, false, true, 0, 0, false));
    assertThat(choose(Set.of())).doesNotContainKey(id(1)).containsKey(id(2));
  }

  @Test
  void noLinksByHalvingWithinTheNearPlaces() {
    // fifteen proven ones up to distance 79: the halving of 2 and 3 lies closer than that
    for (int i = 65; i <= 79; i++) {
      add(i, true, 0, 0);
    }
    for (int i = 1; i <= 7; i++) {
      add(0, false, 9, 0);
      known.set(known.size() - 1, new Candidate(id(0, i), false, false, false, 9, 0, false));
    }
    add(2, false, 9, 0);
    add(3, false, 9, 0);
    assertThat(choose(Set.of())).doesNotContainKeys(id(2), id(3));
  }

  @Test
  void everyHalvingGetsTwoLinks() {
    for (int i = 1; i <= 30; i++) {
      add(i, true, 0, 0);
    }
    for (int i = 128; i < 160; i++) {
      add(i, false, 0, 0);
    }
    assertThat(choose(Set.of()).keySet().stream().filter(k -> (k.getBytes()[0] & 0x80) != 0))
        .hasSize(NeighborChoice.PER_HALVING);
  }

  @Test
  void aHolderStaysWhileReliableThoughNoLongerProven() {
    for (int i = 1; i <= 20; i++) {
      add(i, true, 5, 0);
    }
    known.add(new Candidate(id(200), false, true, true, 1, 0, true));
    assertThat(choose(Set.of(id(200))).get(id(200))).isEqualTo(Place.KEPT);
  }

  @Test
  void theRangeLimitLeavesNoNearPlaceEmpty() {
    for (int i = 1; i <= NeighborChoice.SMALL_NET + 1; i++) {
      add(i, false, 0, 7);
    }
    assertThat(choose(Set.of())).hasSize(NeighborChoice.SMALL_NET);
  }

  @Test
  void anUnreliableRecordGetsNoFarPlace() {
    for (int i = 1; i <= 30; i++) {
      add(i, true, 0, 0);
    }
    known.add(new Candidate(id(128), false, false, true, 0, 0, true));
    assertThat(choose(Set.of())).doesNotContainKey(id(128));
  }

  @Test
  void farPlacesStayWithTheLongestKnownLinks() {
    for (int i = 1; i <= 30; i++) {
      add(i, true, 0, 0);
    }
    for (int i = 128; i < 134; i++) {
      known.add(new Candidate(id(i), false, false, false, 140 - i, 0, true));
    }
    for (int seed = 0; seed < 10; seed++) {
      assertThat(NeighborChoice.choose(own, known, Set.of(), new Random(seed)))
          .containsKeys(id(133), id(132))
          .doesNotContainKeys(id(128), id(129), id(130), id(131));
    }
  }
}
