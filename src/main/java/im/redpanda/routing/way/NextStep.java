package im.redpanda.routing.way;

import im.redpanda.identity.KademliaId;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.function.Predicate;

/** To which linked servers a packet may go, the best first. */
public final class NextStep {
  private NextStep() {}

  private record Nearer(KademliaId id, boolean proven, int prefix, int weight) {}

  /**
   * The target itself; neighbours nearer to it than this node, proven before others, then by shared
   * prefix, weight and distance; on a second try, or if there is nothing else, also the nearest of
   * the rest.
   *
   * @param from who handed the packet in, never a candidate; null at the origin
   * @param neighbours linked servers
   */
  public static List<KademliaId> candidates(
      KademliaId own,
      KademliaId target,
      KademliaId from,
      Collection<KademliaId> neighbours,
      TransitWeights weights,
      Predicate<KademliaId> proven,
      boolean firstTry) {
    List<KademliaId> result = new ArrayList<>();
    List<Nearer> nearer = new ArrayList<>();
    KademliaId other = null;
    for (KademliaId n : neighbours) {
      if (n.equals(from)) {
        continue;
      }
      if (n.equals(target)) {
        result.add(n);
      } else if (Ids.compare(target, n, own) < 0) {
        nearer.add(new Nearer(n, proven.test(n), Ids.commonPrefix(target, n), weights.get(n)));
      } else if (other == null || Ids.compare(target, n, other) < 0) {
        other = n;
      }
    }
    nearer.sort(
        Comparator.comparing((Nearer n) -> !n.proven())
            .thenComparingInt(n -> -n.prefix())
            .thenComparingInt(Nearer::weight)
            .thenComparing(Nearer::id, (a, b) -> Ids.compare(target, a, b)));
    nearer.forEach(n -> result.add(n.id()));
    if (other != null && (!firstTry || result.isEmpty())) {
      result.add(other);
    }
    return result;
  }
}
