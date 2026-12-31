package im.redpanda.routing.way;

import im.redpanda.identity.KademliaId;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** What this node itself has seen of other servers. Time is counted in hours. */
public final class TrustBook {

  public static final int MAX_ENTRIES = 512;
  public static final int START = 40;
  public static final int MAX_POINTS = 100;
  public static final int PROVEN_HOURS = 14 * 24;
  public static final int PROVEN_POINTS = 50;
  public static final int RELIABLE_POINTS = 30;
  public static final int LINKED_HOUR = 1;
  public static final int UNREACHED_HOUR = -1;
  public static final int UNANSWERED = -5;

  /** At most one deduction for missing answers per server in this time. */
  public static final long UNANSWERED_GAP_MS = 10 * 60_000L;

  /** A record as it goes to disk. */
  public record Entry(KademliaId id, long firstSeen, long lastSeen, int points) {}

  private final Map<KademliaId, Entry> entries = new HashMap<>();

  /** Linked, but not yet for an hour. */
  private final Map<KademliaId, Long> arriving = new HashMap<>();

  private final Map<KademliaId, Long> charged = new HashMap<>();

  /**
   * Call once an hour.
   *
   * @param linked servers with a link right now
   * @param missed wanted servers that can be dialled and could not be reached
   */
  public void hourTick(long hour, Set<KademliaId> linked, Collection<KademliaId> missed) {
    for (KademliaId id : linked) {
      if (entries.containsKey(id)) {
        change(id, LINKED_HOUR, hour);
        continue;
      }
      long since = arriving.computeIfAbsent(id, k -> hour);
      if (hour - since >= 1) {
        arriving.remove(id);
        add(new Entry(id, since, hour, START));
      }
    }
    arriving.keySet().retainAll(linked);
    // without any link the fault is more likely our own
    if (!linked.isEmpty()) {
      for (KademliaId id : missed) {
        change(id, UNREACHED_HOUR, -1);
      }
    }
  }

  /** A packet given to this server was never answered, though the link stood. */
  public void unanswered(KademliaId id, long hour, long now) {
    Long last = charged.get(id);
    if (entries.containsKey(id) && (last == null || now - last >= UNANSWERED_GAP_MS)) {
      charged.put(id, now);
      change(id, UNANSWERED, hour);
    }
  }

  private void change(KademliaId id, int by, long seen) {
    entries.computeIfPresent(
        id,
        (k, e) ->
            new Entry(
                k,
                e.firstSeen(),
                Math.max(e.lastSeen(), seen),
                Math.max(0, Math.min(MAX_POINTS, e.points() + by))));
  }

  public boolean proven(KademliaId id, long hour) {
    Entry e = entries.get(id);
    return e != null && proven(e, hour);
  }

  private static boolean proven(Entry e, long hour) {
    return hour - e.firstSeen() >= PROVEN_HOURS && e.points() >= PROVEN_POINTS;
  }

  public boolean recorded(KademliaId id) {
    return entries.containsKey(id);
  }

  public boolean reliable(KademliaId id) {
    Entry e = entries.get(id);
    return e != null && e.points() >= RELIABLE_POINTS;
  }

  /** The hour of the first link, {@link Long#MAX_VALUE} if there is no record. */
  public long firstSeen(KademliaId id) {
    Entry e = entries.get(id);
    if (e != null) {
      return e.firstSeen();
    }
    return arriving.getOrDefault(id, Long.MAX_VALUE);
  }

  /** A full book drops the entry that is not proven and was not seen for longest. */
  private void add(Entry entry) {
    if (entries.size() >= MAX_ENTRIES && !entries.containsKey(entry.id())) {
      entries.values().stream()
          .min(
              Comparator.<Entry, Boolean>comparing(e -> proven(e, entry.lastSeen()))
                  .thenComparingLong(Entry::lastSeen))
          .ifPresent(
              e -> {
                entries.remove(e.id());
                charged.remove(e.id());
              });
    }
    entries.put(entry.id(), entry);
  }

  public List<Entry> export() {
    return new ArrayList<>(entries.values());
  }

  /** Takes over saved records; points and the order of the two times are put within bounds. */
  public void load(Collection<Entry> saved) {
    for (Entry e : saved) {
      long first = Math.max(0, Math.min(e.firstSeen(), e.lastSeen()));
      int points = Math.max(0, Math.min(MAX_POINTS, e.points()));
      add(new Entry(e.id(), first, e.lastSeen(), points));
    }
  }
}
