package im.redpanda.routing.way;

import im.redpanda.identity.KademliaId;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;

/**
 * Which servers a node wants to be linked to: the nearest by XOR distance, mostly proven ones,
 * those that held such a place and stay reliable, and a few for every halving of the distance
 * farther out than the near places. A server that has a record and is not reliable gets neither a
 * near place nor a far one.
 */
public final class NeighborChoice {

  /** Up to this many known servers, all of them are wanted. */
  public static final int SMALL_NET = 20;

  /** Near places for proven nodes; the longest known stand in while there are too few. */
  public static final int NEAR_PROVEN = 15;

  /** Near places for the nearest of all others. */
  public static final int NEAR_OTHER = 5;

  /** Former holders of a proven place that stay while reliable, the longest known first. */
  public static final int KEPT = 15;

  /** Links wanted for every halving of the distance. */
  public static final int PER_HALVING = 2;

  /** Near places for unproven nodes of one address range. */
  public static final int PER_RANGE = 2;

  /**
   * A server that can be dialled or is linked right now.
   *
   * @param firstSeenDay day of the first own link, {@link Long#MAX_VALUE} if there never was one
   * @param recorded there is an own record of it
   * @param range its address range (/24, /48), 0 if unknown
   */
  public record Candidate(
      KademliaId id,
      boolean proven,
      boolean reliable,
      boolean recorded,
      long firstSeenDay,
      int range,
      boolean connected) {}

  /** Why a server is wanted. */
  public enum Place {
    ALL,
    NEAR_PROVEN,
    NEAR_OTHER,
    KEPT,
    FAR
  }

  private NeighborChoice() {}

  /**
   * @param heldProvenPlace those whose place was {@code NEAR_PROVEN} or {@code KEPT} last time
   */
  public static Map<KademliaId, Place> choose(
      KademliaId own, Collection<Candidate> known, Set<KademliaId> heldProvenPlace, Random random) {
    Map<KademliaId, Place> wanted = new LinkedHashMap<>();
    if (known.size() <= SMALL_NET) {
      known.forEach(c -> wanted.put(c.id(), Place.ALL));
      return wanted;
    }
    Comparator<Candidate> distance = (a, b) -> Ids.compare(own, a.id(), b.id());
    List<Candidate> nearest = new ArrayList<>(known);
    nearest.sort(distance);

    int places = 0;
    for (Candidate c : nearest) {
      if (places < NEAR_PROVEN && c.proven() && !distrusted(c)) {
        wanted.put(c.id(), Place.NEAR_PROVEN);
        places++;
      }
    }
    Comparator<Candidate> longestKnown =
        Comparator.comparingLong(Candidate::firstSeenDay).thenComparing(distance);
    List<Candidate> oldest = new ArrayList<>(nearest);
    oldest.sort(longestKnown);
    Map<Integer, Integer> ranges = new HashMap<>();
    int standIns = fill(wanted, oldest, places, NEAR_PROVEN, ranges);
    int others = fill(wanted, nearest, 0, NEAR_OTHER, ranges);
    // places the range limit would leave empty are filled without it
    fill(wanted, oldest, standIns, NEAR_PROVEN, null);
    fill(wanted, nearest, others, NEAR_OTHER, null);

    // the halving of the farthest near place: links by halving only go farther out than that
    int farthestNear =
        wanted.keySet().stream()
            .mapToInt(id -> Ids.commonPrefix(own, id))
            .min()
            .orElse(KademliaId.ID_LENGTH + 1);

    nearest.stream()
        .filter(c -> c.reliable() && !wanted.containsKey(c.id()))
        .filter(c -> heldProvenPlace.contains(c.id()))
        .sorted(Comparator.comparingLong(Candidate::firstSeenDay))
        .limit(KEPT)
        .forEach(c -> wanted.put(c.id(), Place.KEPT));

    far(own, nearest, longestKnown, wanted, farthestNear, random);
    return wanted;
  }

  /** As above, with the random order drawn from this seed. */
  public static Map<KademliaId, Place> choose(
      KademliaId own, Collection<Candidate> known, Set<KademliaId> heldProvenPlace, long seed) {
    return choose(own, known, heldProvenPlace, new Random(seed));
  }

  private static boolean distrusted(Candidate c) {
    return c.recorded() && !c.reliable();
  }

  private static int fill(
      Map<KademliaId, Place> wanted,
      List<Candidate> order,
      int places,
      int limit,
      Map<Integer, Integer> ranges) {
    for (Candidate c : order) {
      if (places >= limit) {
        break;
      }
      if (wanted.containsKey(c.id()) || distrusted(c)) {
        continue;
      }
      if (ranges != null && !c.proven() && c.range() != 0) {
        if (ranges.getOrDefault(c.range(), 0) >= PER_RANGE) {
          continue;
        }
        ranges.merge(c.range(), 1, Integer::sum);
      }
      wanted.put(c.id(), Place.NEAR_OTHER);
      places++;
    }
    return places;
  }

  /** Tops every halving up: existing links first, the longest known first; the rest by chance. */
  private static void far(
      KademliaId own,
      List<Candidate> nearest,
      Comparator<Candidate> longestKnown,
      Map<KademliaId, Place> wanted,
      int farthestNear,
      Random random) {
    int[] held = new int[KademliaId.ID_LENGTH + 1];
    List<Candidate> linked = new ArrayList<>();
    List<Candidate> others = new ArrayList<>();
    for (Candidate c : nearest) {
      if (wanted.containsKey(c.id())) {
        held[Ids.commonPrefix(own, c.id())]++;
      } else if (!distrusted(c)) {
        (c.connected() ? linked : others).add(c);
      }
    }
    linked.sort(longestKnown);
    Collections.shuffle(others, random);
    for (List<Candidate> order : List.of(linked, others)) {
      for (Candidate c : order) {
        int halving = Ids.commonPrefix(own, c.id());
        if (halving < farthestNear && held[halving] < PER_HALVING) {
          wanted.put(c.id(), Place.FAR);
          held[halving]++;
        }
      }
    }
  }
}
