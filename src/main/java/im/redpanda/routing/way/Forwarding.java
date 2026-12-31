package im.redpanda.routing.way;

import im.redpanda.identity.KademliaId;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;

/**
 * The packets a node is passing on. Every event returns what to do; the node sends, answers and
 * runs the timers. Not thread safe.
 *
 * <p>The budget bounds all sends of a packet: a send costs one plus the budget given along, what
 * comes back is never more than was given, and a quarter is held back at the first try for a second
 * one. So a packet is sent at most {@link #MAX_SENDS} times in all.
 *
 * <p>Running packets hold their body and are bounded by count and bytes, with a share for each
 * neighbour. Finished ones are remembered apart from that, bounded by number only. What neighbours
 * still owe an answer for is kept apart from both, a short list for each.
 */
public final class Forwarding {

  /** What a node starts its own packet with. */
  public static final int START_BUDGET = 17;

  /** The most that goes over a link: what remains of the start after the first send. */
  public static final int MAX_LINK_BUDGET = 12;

  /** All sends of one packet among servers that keep these rules: what its origin starts with. */
  public static final int MAX_SENDS = START_BUDGET;

  public static final int RESERVE_DIVISOR = 4;
  public static final int TRIES = 2;
  public static final long TIMEOUT_MS = 300;
  public static final long TIMEOUT_PER_BUDGET_MS = 150;
  public static final long KEPT_MS = 5 * 60_000L;

  /** Bounds of the running packets; half of each is left to proven neighbours. */
  public static final int MAX_PACKETS = 2048;

  public static final long MAX_BYTES = 16L << 20;

  /** One neighbour's share of all bounds. */
  public static final int NEIGHBOUR_SHARE = 8;

  /** How many finished packets are remembered. */
  public static final int MAX_FINISHED = 4096;

  /** How many answers are waited for from one neighbour; more are not noted. */
  public static final int MAX_OWED = 16;

  /** The first 16 bytes of the hash over target, kind and body. */
  public record Key(long high, long low) {}

  public enum Outcome {
    ARRIVED,
    NO_WAY,
    BUSY
  }

  /**
   * What the node does next. It holds the body of a packet only if {@link #arrives} returns a
   * {@link Send}; what {@code arrives} returns otherwise frees nothing, as the answer to a copy
   * says nothing about the one that runs. From every other event an {@link Answer} ends the packet.
   */
  public sealed interface Action {}

  /**
   * Pass the packet on and report a {@link #timeout} for this send after the time given, or {@link
   * #notSent} at once if it could not be queued.
   *
   * @param attempt 1 for the first try of this server, 2 for the second
   * @param number different for every send
   */
  public record Send(Key key, KademliaId to, int budget, long timeoutMs, int attempt, long number)
      implements Action {}

  /** Tell {@code to} what became of the packet; null at the origin. */
  public record Answer(Key key, KademliaId to, Outcome outcome, int rest) implements Action {}

  /**
   * A neighbour did not answer for a packet although its link stood; reported {@link #KEPT_MS}
   * after the send, so that a late answer counts.
   */
  public record Unanswered(KademliaId neighbour) implements Action {}

  /** The packet is for this node: open it. */
  public record Deliver(Key key) implements Action {}

  private static final class Packet {
    KademliaId target;
    KademliaId from;
    boolean proven;
    int bytes;
    Outcome outcome; // null while running
    long since;
    final List<KademliaId> tried = new ArrayList<>(TRIES);
    final Set<KademliaId> unsent = new HashSet<>();
    boolean noted; // the pending send added to what its neighbour owes
    long number; // of the pending send
    KademliaId pending;
    int given;
    int rest;
  }

  private final KademliaId own;
  private final TransitWeights weights;
  private final Predicate<KademliaId> proven;
  private final Map<Key, Packet> running = new LinkedHashMap<>();

  /** In the order they finished. */
  private final Map<Key, Packet> finished = new LinkedHashMap<>();

  /** The finished packets of every sender, this node's own ones under its own id. */
  private final Map<KademliaId, Set<Key>> finishedFrom = new HashMap<>();

  /** For every neighbour the packets it owes an answer for, and until when one counts. */
  private final Map<KademliaId, Map<Key, Long>> owed = new LinkedHashMap<>();

  private long sends;

  /**
   * @param proven whether a neighbour is proven by this node's own record
   */
  public Forwarding(KademliaId own, TransitWeights weights, Predicate<KademliaId> proven) {
    this.own = own;
    this.weights = weights;
    this.proven = proven;
  }

  int running() {
    return running.size();
  }

  int finished() {
    return finished.size();
  }

  /**
   * A packet came in. Without room for it the answer is BUSY with the budget that came, and nothing
   * is sent.
   *
   * @param from null at the origin, where the budget given does not matter
   * @param neighbours linked servers
   */
  public List<Action> arrives(
      Key key,
      KademliaId target,
      KademliaId from,
      int budget,
      int bytes,
      Collection<KademliaId> neighbours,
      long now) {
    List<Action> out = new ArrayList<>(2);
    budget = from == null ? START_BUDGET : Math.max(0, Math.min(budget, MAX_LINK_BUDGET));
    Packet before = finished.get(key);
    if (running.containsKey(key) || (before != null && before.outcome == Outcome.ARRIVED)) {
      Outcome answer = running.containsKey(key) ? Outcome.BUSY : Outcome.ARRIVED;
      out.add(new Answer(key, from, answer, budget));
      return out;
    }
    Packet p = new Packet();
    p.target = target;
    p.from = from;
    p.proven = from == null || proven.test(from);
    p.bytes = bytes;
    p.since = now;
    p.rest = budget;
    if (target.equals(own)) {
      finish(key, p, Outcome.ARRIVED);
      out.add(new Answer(key, from, Outcome.ARRIVED, 0));
      out.add(new Deliver(key));
      return out;
    }
    if (budget == 0 || !fits(p)) {
      out.add(new Answer(key, from, Outcome.BUSY, budget));
      return out;
    }
    drop(key); // a failed one may come again
    running.put(key, p);
    send(key, p, neighbours, out, now);
    return out;
  }

  /** A neighbour answered. */
  public List<Action> result(
      Key key,
      KademliaId neighbour,
      Outcome outcome,
      int rest,
      Collection<KademliaId> neighbours,
      long now) {
    List<Action> out = new ArrayList<>(1);
    boolean waitedFor = settle(neighbour, key);
    Packet p = running.containsKey(key) ? running.get(key) : finished.get(key);
    // one waited for may have been asked in an earlier round of this key
    if (p == null || !(waitedFor || p.tried.contains(neighbour))) {
      return out;
    }
    if (p.outcome == Outcome.ARRIVED) {
      return out;
    }
    if (outcome == Outcome.ARRIVED) {
      // also late, from a try given up on
      weights.arrived(neighbour);
      drop(key);
      p.since = now;
      finish(key, p, Outcome.ARRIVED);
      out.add(new Answer(key, p.from, Outcome.ARRIVED, 0));
    } else if (neighbour.equals(p.pending)) {
      if (outcome == Outcome.NO_WAY) {
        weights.failed(neighbour);
      }
      p.rest += Math.max(0, Math.min(rest, p.given));
      send(key, p, neighbours, out, now);
    }
    return out;
  }

  /** The time of a send is over. */
  public List<Action> timeout(Key key, long number, Collection<KademliaId> neighbours, long now) {
    List<Action> out = new ArrayList<>(1);
    Packet p = running.get(key);
    if (p != null && p.number == number) {
      weights.failed(p.pending);
      send(key, p, neighbours, out, now);
    }
    return out;
  }

  /**
   * A send could not be queued. It does not count as a try and costs no budget; that neighbour is
   * passed over for this packet.
   */
  public List<Action> notSent(Key key, long number, Collection<KademliaId> neighbours, long now) {
    List<Action> out = new ArrayList<>(1);
    Packet p = running.get(key);
    if (p != null && p.number == number) {
      p.tried.remove(p.pending);
      if (p.noted) {
        settle(p.pending, key);
      }
      p.unsent.add(p.pending);
      p.rest += 1 + p.given;
      send(key, p, neighbours, out, now);
    }
    return out;
  }

  /** The link to a neighbour broke; its weight and what it owes go with it. */
  public List<Action> linkLost(KademliaId neighbour, Collection<KademliaId> neighbours, long now) {
    List<Action> out = new ArrayList<>();
    weights.forget(neighbour);
    owed.remove(neighbour);
    for (Map.Entry<Key, Packet> entry : new ArrayList<>(running.entrySet())) {
      if (neighbour.equals(entry.getValue().pending)) {
        send(entry.getKey(), entry.getValue(), neighbours, out, now);
      }
    }
    return out;
  }

  /**
   * Reports answers that did not come, forgets finished packets after {@link #KEPT_MS} and gives up
   * running ones nothing came of in that time.
   */
  public List<Action> expire(long now) {
    List<Action> out = new ArrayList<>();
    owed.forEach(
        (neighbour, list) ->
            list.values().removeIf(until -> now >= until && out.add(new Unanswered(neighbour))));
    owed.values().removeIf(Map::isEmpty);
    for (Key key : new ArrayList<>(finished.keySet())) {
      if (now - finished.get(key).since >= KEPT_MS) {
        drop(key);
      }
    }
    for (Key key : new ArrayList<>(running.keySet())) {
      Packet p = running.get(key);
      if (now - p.since >= KEPT_MS) {
        p.since = now;
        finish(key, p, Outcome.NO_WAY);
        out.add(new Answer(key, p.from, Outcome.NO_WAY, p.rest));
      }
    }
    return out;
  }

  /** Notes that an answer is due; false if it already was or the list is full. */
  private boolean owe(KademliaId neighbour, Key key, long now) {
    Map<Key, Long> list = owed.computeIfAbsent(neighbour, n -> new LinkedHashMap<>());
    return list.size() < MAX_OWED && list.putIfAbsent(key, now + KEPT_MS) == null;
  }

  /** Whether an answer for this packet was waited for; it is not any more. */
  private boolean settle(KademliaId neighbour, Key key) {
    Map<Key, Long> list = owed.get(neighbour);
    if (list == null || list.remove(key) == null) {
      return false;
    }
    if (list.isEmpty()) {
      owed.remove(neighbour);
    }
    return true;
  }

  /** The next try, or giving up. */
  private void send(
      Key key, Packet p, Collection<KademliaId> neighbours, List<Action> out, long now) {
    // with a neighbour passed over there may still be a way later
    Outcome outcome = p.unsent.isEmpty() ? Outcome.NO_WAY : Outcome.BUSY;
    p.since = now;
    p.pending = null;
    p.number = 0;
    if (p.tried.size() < TRIES) {
      boolean first = p.tried.isEmpty();
      List<KademliaId> open = new ArrayList<>(neighbours);
      open.removeAll(p.unsent);
      for (KademliaId to :
          NextStep.candidates(own, p.target, p.from, open, weights, proven, first)) {
        if (p.tried.contains(to)) {
          continue;
        }
        int given = p.rest - 1 - (first ? p.rest / RESERVE_DIVISOR : 0);
        given = Math.min(given, MAX_LINK_BUDGET);
        // without budget only the target itself can still use the packet
        if (p.rest < 1 || (given < 1 && !to.equals(p.target))) {
          outcome = Outcome.BUSY;
          break;
        }
        p.rest -= 1 + given;
        p.given = given;
        p.pending = to;
        p.number = ++sends;
        p.tried.add(to);
        p.noted = owe(to, key, now);
        long timeout = TIMEOUT_MS + TIMEOUT_PER_BUDGET_MS * given;
        out.add(new Send(key, to, given, timeout, p.tried.size(), p.number));
        return;
      }
    }
    finish(key, p, outcome);
    out.add(new Answer(key, p.from, outcome, p.rest));
  }

  /**
   * Remembers a packet as over; its body is not needed any more. A sender beyond its share loses
   * its own oldest one, otherwise a full memory loses the oldest of all.
   */
  private void finish(Key key, Packet p, Outcome outcome) {
    running.remove(key);
    p.outcome = outcome;
    p.pending = null;
    p.number = 0;
    p.bytes = 0;
    p.unsent.clear();
    Set<Key> mine = finishedFrom.get(sender(p));
    if (mine != null && mine.size() >= MAX_FINISHED / NEIGHBOUR_SHARE) {
      drop(mine.iterator().next());
    } else if (finished.size() >= MAX_FINISHED) {
      drop(finished.keySet().iterator().next());
    }
    finished.put(key, p);
    finishedFrom.computeIfAbsent(sender(p), k -> new LinkedHashSet<>()).add(key);
  }

  private KademliaId sender(Packet p) {
    return p.from == null ? own : p.from;
  }

  /** Takes a finished packet out, if there is one of this key. */
  private void drop(Key key) {
    Packet p = finished.remove(key);
    if (p != null) {
      Set<Key> mine = finishedFrom.get(sender(p));
      mine.remove(key);
      if (mine.isEmpty()) {
        finishedFrom.remove(sender(p));
      }
    }
  }

  /** Whether there is room for one more running packet. */
  private boolean fits(Packet p) {
    return room(p, other -> true, 1)
        && (p.proven || room(p, other -> !other.proven, 2))
        && (p.from == null || room(p, other -> p.from.equals(other.from), NEIGHBOUR_SHARE));
  }

  /** Whether the packets counted, with this one, stay within their share of both bounds. */
  private boolean room(Packet p, Predicate<Packet> counted, int share) {
    int count = 0;
    long bytes = p.bytes;
    for (Packet other : running.values()) {
      if (counted.test(other)) {
        count++;
        bytes += other.bytes;
      }
    }
    return count < MAX_PACKETS / share && bytes <= MAX_BYTES / share;
  }
}
