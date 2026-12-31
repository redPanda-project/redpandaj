package im.redpanda.routing.way;

import im.redpanda.identity.KademliaId;
import im.redpanda.routing.way.Forwarding.Action;
import im.redpanda.routing.way.Forwarding.Key;
import im.redpanda.routing.way.Forwarding.Outcome;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Random;
import java.util.Set;

/**
 * An event driven network with virtual time. It moves messages and time; every decision of the
 * {@code CORE} rule is made by the production classes. {@code BEFORE} is a simple model of what
 * nodes do without them: links by chance, passed on directly or strictly nearer.
 */
final class WaySim {

  enum Rule {
    CORE,
    BEFORE
  }

  enum Bad {
    NONE,
    SILENT
  }

  static final class Config {
    int n = 50;
    double hidden = 0.5;
    Rule rule = Rule.CORE;
    double bad;
    boolean churn = true;
    int sessionMinutes = 8 * 60;
    double blocked; // share of pairs that cannot link although one of them could be dialled
    long seed = 1;
  }

  private static final long MINUTE = 60_000;
  private static final int SEEDS = 3;
  private static final int BOOK = 200;
  private static final int MAX_LINKS = 400;
  private static final int PACKET_BYTES = 1024;

  private static final class Link {
    final Node peer;
    final boolean dialled;

    Link(Node peer, boolean dialled) {
      this.peer = peer;
      this.dialled = dialled;
    }
  }

  private static final class Node {
    KademliaId id;
    int index;
    boolean hidden;
    boolean seed;
    boolean online;
    int life;
    Bad bad = Bad.NONE;
    int range;
    final LinkedHashMap<KademliaId, Link> links = new LinkedHashMap<>();
    final LinkedHashSet<KademliaId> book = new LinkedHashSet<>();
    final TrustBook trust = new TrustBook();
    final Set<KademliaId> unreachable = new HashSet<>();
    final Set<KademliaId> held = new HashSet<>();
    final Set<KademliaId> wanted = new LinkedHashSet<>();
    final Map<KademliaId, Long> unwantedSince = new LinkedHashMap<>();
    TransitWeights weights;
    Forwarding forwarding;
    Map<Key, Integer> depth;
    int asked;
  }

  static final class Shot {
    Node origin;
    Node target;
    long sentAt;
    long delivered = -1;
    boolean second;
    boolean firstPath;
    int hops;
    int sends;
    final Set<Node> seen = new HashSet<>();
  }

  private record Message(Key key, Node target, int budget, int hops, Shot shot) {}

  private record Event(long at, long order, Runnable run) implements Comparable<Event> {
    @Override
    public int compareTo(Event o) {
      int c = Long.compare(at, o.at);
      return c != 0 ? c : Long.compare(order, o.order);
    }
  }

  final Config config;
  private final Random random;
  private final PriorityQueue<Event> events = new PriorityQueue<>();
  private final List<Node> nodes = new ArrayList<>();
  private final Map<KademliaId, Node> byId = new HashMap<>();
  private final Map<Key, Message> inFlight = new HashMap<>();
  private long now;
  private long order;
  private long hour;
  private long keys;
  private boolean aging;
  long resultBytes;

  WaySim(Config config) {
    this.config = config;
    this.random = new Random(config.seed);
    int hidden = Math.min(config.n - 1, (int) Math.round(config.n * config.hidden));
    int publics = config.n - hidden;
    List<Boolean> kinds = new ArrayList<>();
    for (int i = SEEDS; i < config.n; i++) {
      kinds.add(i - Math.min(SEEDS, publics) < hidden && kinds.size() < hidden);
    }
    Collections.shuffle(kinds, random);
    for (int i = 0; i < config.n; i++) {
      boolean isHidden = i >= SEEDS && kinds.get(i - SEEDS);
      if (i < SEEDS) {
        isHidden = i >= publics;
      }
      create(newId(), isHidden, i < SEEDS && !isHidden);
    }
    int bad = (int) Math.round(config.n * config.bad);
    List<Node> candidates = new ArrayList<>(nodes);
    candidates.removeIf(n -> n.seed);
    Collections.shuffle(candidates, random);
    for (int i = 0; i < Math.min(bad, candidates.size()); i++) {
      candidates.get(i).bad = Bad.SILENT;
    }
    every(60 * MINUTE, 60 * MINUTE, this::hourTick);
  }

  private KademliaId newId() {
    byte[] bytes = new byte[KademliaId.ID_LENGTH_BYTES];
    random.nextBytes(bytes);
    return new KademliaId(bytes);
  }

  private Node create(KademliaId id, boolean hidden, boolean seed) {
    Node node = new Node();
    node.id = id;
    node.index = nodes.size();
    // every fourth server sits in the address range of another one
    node.range = node.index % 4 == 3 ? nodes.get(random.nextInt(node.index)).range : node.index + 1;
    node.hidden = hidden;
    node.seed = seed;
    nodes.add(node);
    byId.put(id, node);
    return node;
  }

  // ------------------------------------------------------------------ time

  private void at(long delay, Runnable run) {
    events.add(new Event(now + delay, order++, run));
  }

  private void every(long first, long period, Runnable run) {
    at(
        first,
        () -> {
          run.run();
          every(period, period, run);
        });
  }

  /** A periodic task of one life of a node. */
  private void every(Node node, long first, long period, Runnable run) {
    int life = node.life;
    at(
        first,
        () -> {
          if (node.life == life) {
            run.run();
            every(node, period, period, run);
          }
        });
  }

  private void later(Node node, long delay, Runnable run) {
    int life = node.life;
    at(
        delay,
        () -> {
          if (node.life == life && node.online) {
            run.run();
          }
        });
  }

  void run(long duration) {
    long end = now + duration;
    while (!events.isEmpty() && events.peek().at() <= end) {
      Event e = events.poll();
      now = e.at();
      e.run().run();
    }
    now = end;
  }

  private long delay() {
    return 20 + random.nextInt(101);
  }

  private long exponential(long mean) {
    return (long) (-mean * Math.log(1 - random.nextDouble()));
  }

  // ------------------------------------------------------------------ life

  /** Brings all nodes not yet started online within a minute. */
  void start() {
    for (Node node : nodes) {
      if (node.life == 0) {
        at(node.seed ? 0 : 100 + random.nextInt(50_000), () -> join(node));
      }
    }
  }

  private void join(Node node) {
    node.life++;
    node.online = true;
    node.weights = new TransitWeights();
    node.forwarding = new Forwarding(node.id, node.weights, id -> node.trust.proven(id, hour));
    node.depth = new HashMap<>();
    for (Node seed : nodes.subList(0, Math.min(SEEDS, nodes.size()))) {
      if (!seed.hidden && seed != node) {
        node.book.add(seed.id);
      }
    }
    every(node, 100, MINUTE, () -> round(node));
    // quick rounds at the start, as the lists of peers come in
    for (int i = 1; i <= 4; i++) {
      later(node, i * 2_000L, () -> round(node));
    }
    every(node, 5_000 + random.nextInt(20_000), 5 * MINUTE, () -> askPeers(node));
    later(node, 3_000, () -> askPeers(node));
    if (config.rule == Rule.CORE) {
      every(node, MINUTE, MINUTE, () -> act(node, node.forwarding.expire(now), null));
    }
    if (config.churn && !node.seed) {
      later(node, exponential(config.sessionMinutes * MINUTE), () -> leave(node));
    }
  }

  private void leave(Node node) {
    node.online = false;
    node.life++;
    boolean crash = random.nextBoolean();
    for (Link link : new ArrayList<>(node.links.values())) {
      Node peer = link.peer;
      int peerLife = peer.life;
      at(
          crash ? 5_000 : delay(),
          () -> {
            Link back = peer.links.get(node.id);
            if (peer.life == peerLife && back != null && back.peer == node && !node.online) {
              unlink(peer, node.id);
            }
          });
    }
    node.links.clear();
    node.unwantedSince.clear();
    at(exponential(15 * MINUTE), () -> join(node));
  }

  // ------------------------------------------------------------------ links

  private void dial(Node from, Node to) {
    later(
        from,
        2 * delay(),
        () -> {
          if (!to.online || to.hidden || from.links.containsKey(to.id)) {
            return;
          }
          if (blocked(from, to)) {
            from.unreachable.add(to.id);
            return;
          }
          if (to.links.size() >= MAX_LINKS && !makeRoom(to)) {
            return;
          }
          from.links.put(to.id, new Link(to, true));
          to.links.put(from.id, new Link(from, false));
          connected(from, to);
          connected(to, from);
        });
  }

  private boolean blocked(Node a, Node b) {
    long pair = Math.min(a.index, b.index) * 100_003L + Math.max(a.index, b.index) + config.seed;
    return config.blocked > 0
        && new Random(pair * 0x9E3779B97F4A7C15L).nextDouble() < config.blocked;
  }

  private boolean makeRoom(Node node) {
    for (Link link : node.links.values()) {
      if (!node.wanted.contains(link.peer.id) && !node.trust.proven(link.peer.id, hour)) {
        close(node, link.peer);
        return true;
      }
    }
    return false;
  }

  private void connected(Node node, Node peer) {
    if (!peer.hidden) {
      learn(node, List.of(peer.id));
    }
    later(node, delay(), () -> sendPeers(node, peer));
  }

  private void close(Node a, Node b) {
    unlink(a, b.id);
    unlink(b, a.id);
  }

  private void unlink(Node node, KademliaId peer) {
    if (node.links.remove(peer) == null) {
      return;
    }
    node.unwantedSince.remove(peer);
    act(node, node.forwarding.linkLost(peer, node.links.keySet(), now), null);
  }

  private void round(Node node) {
    if (config.rule == Rule.BEFORE) {
      roundBefore(node);
      return;
    }
    Set<KademliaId> ids = new LinkedHashSet<>(node.links.keySet());
    ids.addAll(node.book);
    List<NeighborChoice.Candidate> known = new ArrayList<>(ids.size());
    for (KademliaId id : ids) {
      Node other = byId.get(id);
      boolean linked = node.links.containsKey(id);
      if (!linked && (other.hidden || other == node || node.unreachable.contains(id))) {
        continue;
      }
      long seen = node.trust.firstSeen(id);
      known.add(
          new NeighborChoice.Candidate(
              id,
              node.trust.proven(id, hour),
              node.trust.reliable(id),
              node.trust.recorded(id),
              seen == Long.MAX_VALUE ? seen : seen / 24,
              other.range,
              linked));
    }
    Map<KademliaId, NeighborChoice.Place> wanted =
        NeighborChoice.choose(node.id, known, node.held, random);
    node.held.clear();
    node.wanted.clear();
    wanted.forEach(
        (id, place) -> {
          node.wanted.add(id);
          if (place == NeighborChoice.Place.NEAR_PROVEN || place == NeighborChoice.Place.KEPT) {
            node.held.add(id);
          }
          node.unwantedSince.remove(id);
          if (!node.links.containsKey(id)) {
            dial(node, byId.get(id));
          }
        });
    boolean closed = false;
    for (Link link : new ArrayList<>(node.links.values())) {
      if (link.dialled && !node.wanted.contains(link.peer.id)) {
        long since = node.unwantedSince.computeIfAbsent(link.peer.id, k -> now);
        if (aging || (!closed && now - since >= 10 * MINUTE)) {
          close(node, link.peer);
          closed = true;
        }
      }
    }
  }

  private void roundBefore(Node node) {
    List<KademliaId> free = new ArrayList<>(node.book);
    free.removeIf(id -> node.links.containsKey(id) || id.equals(node.id));
    for (int i = node.links.size(); i < 20 && !free.isEmpty(); i++) {
      dial(node, byId.get(free.remove(random.nextInt(free.size()))));
    }
    while (node.links.size() > 50) {
      List<Link> links = new ArrayList<>(node.links.values());
      close(node, links.get(random.nextInt(links.size())).peer);
    }
  }

  private void hourTick() {
    hour++;
    for (Node node : nodes) {
      if (node.online) {
        List<KademliaId> missed = new ArrayList<>();
        for (KademliaId id : node.wanted) {
          Node other = byId.get(id);
          if (!other.online && !other.hidden) {
            missed.add(id);
          }
        }
        node.trust.hourTick(hour, node.links.keySet(), missed);
      }
    }
  }

  /** Moves the clock of the trust on by whole days, without traffic in between. */
  void age(int days) {
    aging = true;
    for (int day = 0; day < days; day++) {
      for (int h = 0; h < 24; h++) {
        hourTick();
      }
      for (Node node : nodes) {
        if (node.online) {
          round(node);
        }
      }
      run(1_000);
    }
    aging = false;
  }

  // ------------------------------------------------------------------ what nodes tell each other

  private void askPeers(Node node) {
    if (node.links.isEmpty()) {
      return;
    }
    List<Link> links = new ArrayList<>(node.links.values());
    Node ask = links.get(random.nextInt(links.size())).peer;
    if (++node.asked % 2 == 0) {
      for (Link link : links) {
        if (Ids.compare(node.id, link.peer.id, ask.id) < 0) {
          ask = link.peer;
        }
      }
    }
    Node from = ask;
    later(from, delay(), () -> sendPeers(from, node));
  }

  private void sendPeers(Node from, Node to) {
    List<KademliaId> entries = new ArrayList<>(from.book);
    entries.remove(to.id);
    if (entries.size() > BOOK) {
      entries.sort((a, b) -> Ids.compare(to.id, a, b));
      Collections.shuffle(entries.subList(BOOK / 2, entries.size()), random);
      entries = new ArrayList<>(entries.subList(0, BOOK));
    }
    List<KademliaId> list = entries;
    later(to, delay(), () -> learn(to, list));
  }

  /** At most 20 new names per list: the 10 nearest to oneself, then by chance. */
  private void learn(Node node, List<KademliaId> named) {
    List<KademliaId> fresh = new ArrayList<>(named);
    fresh.removeIf(id -> id.equals(node.id) || node.book.contains(id));
    if (fresh.size() > 20) {
      fresh.sort((a, b) -> Ids.compare(node.id, a, b));
      Collections.shuffle(fresh.subList(10, fresh.size()), random);
      fresh = fresh.subList(0, 20);
    }
    node.book.addAll(fresh);
    while (node.book.size() > BOOK) {
      KademliaId worst = null;
      for (KademliaId id : node.book) {
        if (!node.links.containsKey(id) && (worst == null || Ids.compare(node.id, id, worst) > 0)) {
          worst = id;
        }
      }
      if (worst == null) {
        break; // every address is in use
      }
      node.book.remove(worst);
    }
  }

  // ------------------------------------------------------------------ packets

  Shot shoot(int originIndex, int targetIndex) {
    Shot shot = new Shot();
    shot.origin = nodes.get(originIndex);
    shot.target = nodes.get(targetIndex);
    shot.sentAt = now;
    receive(shot.origin, null, new Message(new Key(0, ++keys), shot.target, 0, 0, shot));
    return shot;
  }

  private void transmit(Node from, KademliaId to, Message message) {
    Link link = from.links.get(to);
    if (link == null) {
      return;
    }
    message.shot().sends++;
    Node peer = link.peer;
    later(peer, delay(), () -> receive(peer, from, message));
  }

  private void receive(Node node, Node from, Message message) {
    if (node != message.target() && node.bad != Bad.NONE) {
      return;
    }
    if (config.rule == Rule.BEFORE) {
      receiveBefore(node, message);
      return;
    }
    node.depth.putIfAbsent(message.key(), message.hops());
    inFlight.put(message.key(), message);
    act(
        node,
        node.forwarding.arrives(
            message.key(),
            message.target().id,
            from == null ? null : from.id,
            message.budget(),
            PACKET_BYTES,
            node.links.keySet(),
            now),
        message);
  }

  private void act(Node node, List<Action> actions, Message cause) {
    for (Action action : actions) {
      if (action instanceof Forwarding.Unanswered u) {
        node.trust.unanswered(u.neighbour(), hour, now);
      } else if (action instanceof Forwarding.Send send) {
        Message m = inFlight.get(send.key());
        if (send.attempt() > 1 && m.shot().delivered < 0) {
          m.shot().second = true;
        }
        int hops = node.depth.getOrDefault(send.key(), 0) + 1;
        transmit(
            node, send.to(), new Message(send.key(), m.target(), send.budget(), hops, m.shot()));
        later(
            node,
            send.timeoutMs(),
            () ->
                act(
                    node,
                    node.forwarding.timeout(send.key(), send.number(), node.links.keySet(), now),
                    null));
      } else if (action instanceof Forwarding.Answer a) {
        if (a.to() != null) {
          answer(node, a.to(), a.key(), a.outcome(), a.rest());
        }
      } else {
        deliver(cause);
      }
    }
  }

  private void answer(Node node, KademliaId to, Key key, Outcome outcome, int rest) {
    Link link = node.links.get(to);
    if (link == null || config.rule == Rule.BEFORE) {
      return;
    }
    resultBytes += 23;
    Node peer = link.peer;
    later(
        peer,
        delay(),
        () ->
            act(
                peer,
                peer.forwarding.result(key, node.id, outcome, rest, peer.links.keySet(), now),
                null));
  }

  private void deliver(Message message) {
    Shot shot = message.shot();
    if (shot.delivered < 0) {
      shot.delivered = now;
      shot.firstPath = !shot.second;
      shot.hops = message.hops();
    }
  }

  private void receiveBefore(Node node, Message message) {
    Shot shot = message.shot();
    // the same packet a second time is dropped
    if (!shot.seen.add(node)) {
      return;
    }
    Node target = message.target();
    if (node == target) {
      deliver(message);
      return;
    }
    KademliaId next = node.links.containsKey(target.id) ? target.id : null;
    if (next == null) {
      for (KademliaId id : node.links.keySet()) {
        if (Ids.compare(target.id, id, next == null ? node.id : next) < 0) {
          next = id;
        }
      }
    }
    if (next != null) {
      transmit(node, next, new Message(message.key(), target, 0, message.hops() + 1, shot));
    }
  }

  // ------------------------------------------------------------------ what the runs need

  /**
   * Per cent of the records about online servers, in the books of honest nodes, that are no longer
   * reliable: of honest / of bad ones.
   */
  String trust() {
    int[] all = new int[2];
    int[] out = new int[2];
    for (Node node : nodes) {
      if (node.bad != Bad.NONE) {
        continue;
      }
      for (TrustBook.Entry e : node.trust.export()) {
        Node other = byId.get(e.id());
        if (!other.online) {
          continue;
        }
        int kind = other.bad != Bad.NONE ? 1 : 0;
        all[kind]++;
        out[kind] += e.points() < TrustBook.RELIABLE_POINTS ? 1 : 0;
      }
    }
    return String.format(
        "%.2f/%.2f", 100.0 * out[0] / Math.max(1, all[0]), 100.0 * out[1] / Math.max(1, all[1]));
  }

  /** Indexes of nodes that are online and behave. */
  List<Integer> honest() {
    List<Integer> result = new ArrayList<>();
    for (Node node : nodes) {
      if (node.online && node.bad == Bad.NONE) {
        result.add(node.index);
      }
    }
    return result;
  }

  Random random() {
    return random;
  }

  /** Random pairs, spread evenly over the time; then half a minute to finish. */
  List<Shot> load(int count, long duration) {
    List<Shot> shots = new ArrayList<>(count);
    for (int i = 0; i < count; i++) {
      run(duration / count);
      List<Integer> online = honest();
      int to = online.get(random.nextInt(online.size()));
      int from = to;
      while (from == to) {
        from = online.get(random.nextInt(online.size()));
      }
      shots.add(shoot(from, to));
    }
    run(30_000);
    return shots;
  }

  /** Median and maximum links of the public or the hidden nodes. */
  String links(boolean hidden) {
    List<Integer> sizes = new ArrayList<>();
    for (Node node : nodes) {
      if (node.online && node.hidden == hidden) {
        sizes.add(node.links.size());
      }
    }
    if (sizes.isEmpty()) {
      return "-";
    }
    Collections.sort(sizes);
    return sizes.get(sizes.size() / 2) + "/" + sizes.get(sizes.size() - 1);
  }

  /** New nodes that join now; their indexes. */
  List<Integer> add(int count, boolean hidden) {
    List<Integer> result = new ArrayList<>();
    for (int i = 0; i < count; i++) {
      result.add(create(newId(), hidden, false).index);
    }
    start();
    return result;
  }

  /** New nodes that join now, a share of them hidden. */
  void grow(int count) {
    for (int i = 0; i < count; i++) {
      create(newId(), random.nextDouble() < config.hidden, false);
    }
    start();
  }

  /** Keeps a node from leaving. */
  void pin(int index) {
    nodes.get(index).seed = true;
  }
}
