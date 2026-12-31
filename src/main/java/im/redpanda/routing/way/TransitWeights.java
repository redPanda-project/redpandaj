package im.redpanda.routing.way;

import im.redpanda.identity.KademliaId;
import java.util.HashMap;
import java.util.Map;

/** How well packets given to each neighbour have fared; small is good. Kept while it is linked. */
public final class TransitWeights {

  public static final int START = 2;
  public static final int BEST = 1;
  public static final int WORST = 15;
  public static final int FAILURE = 3;

  private final Map<KademliaId, Integer> weights = new HashMap<>();

  public int get(KademliaId neighbour) {
    return weights.getOrDefault(neighbour, START);
  }

  public void arrived(KademliaId neighbour) {
    weights.put(neighbour, Math.max(BEST, get(neighbour) - 1));
  }

  /** The neighbour answered that it has no way, or did not answer in time. */
  public void failed(KademliaId neighbour) {
    weights.put(neighbour, Math.min(WORST, get(neighbour) + FAILURE));
  }

  /** The link is gone. */
  public void forget(KademliaId neighbour) {
    weights.remove(neighbour);
  }
}
