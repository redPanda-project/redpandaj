package im.redpanda.ops;

import java.net.InetAddress;
import java.util.ArrayDeque;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Caps how many handles (for example half-open handshakes) one source may hold at the same time.
 * Where {@link SourceRateLimiter} bounds how fast a source may start new work, this bounds how much
 * of it the source can have open at once, whatever the rate.
 *
 * <p><b>Key.</b> One cap per IPv4 address, including the IPv6 forms that carry one (IPv4-mapped,
 * 6to4, Teredo), see {@link SourceRateLimiter#sourceOf}; and one cap per /48 for native IPv6, so
 * that the /64s of one /48 share a single cap (see {@link SourceRateLimiter#aggregateOf}). The two
 * kinds of key have their own cap value.
 *
 * <p><b>Further levels, both optional.</b> A cap per native IPv6 /64 (one source, see {@link
 * SourceRateLimiter#sourceOf}) below the /48: a source at it loses its own oldest handle. And a cap
 * on all handles together: when it is full, the oldest handle of the largest group gives way, the
 * group being the /48 or IPv4 address with the most handles, among those the source with the most,
 * and on a tie the oldest handle of all.
 *
 * <p><b>When a key is full,</b> {@link #acquire} still admits the new handle and evicts the oldest
 * handle of the same key instead: the caller gets it back and ends it. Through {@link #acquire} a
 * source that keeps its handles open therefore only ever displaces its own oldest ones, never those
 * of other keys, and a new handle is never turned away.
 *
 * <p><b>Oldest overall.</b> The cap also keeps the order in which all held handles were acquired,
 * across keys. A caller whose own, shared budget is full can take a new handle in place of the
 * oldest one overall ({@link #acquireInPlaceOfOldest}) or give that one up alone ({@link
 * #evictOldest}). Within the per-key caps several keys together can still hold many handles; this
 * lets a caller bound the total without turning the newest handle away.
 *
 * <p><b>Bounded bookkeeping.</b> Only held handles are stored, each once: the number of entries is
 * the number of open handles, and a key whose last handle is released is removed. Releasing a
 * handle that is not held (never acquired, already released, or evicted) does nothing, so a count
 * can neither go negative nor leak. Handles are compared by identity.
 *
 * <p><b>Threads.</b> Every method is {@code synchronized}; none calls out while holding the lock.
 * Acquire, release and eviction cost O(cap) for the key concerned; giving way to the largest group
 * costs O(handles held).
 *
 * <p>Self-contained (JDK only) and free of policy: the numbers belong to the caller.
 *
 * @param <H> the handle type
 */
public final class SourceConcurrencyCap<H> {

  /** A cap key: an IPv4 address (32 bits) or the upper 48 bits of a native IPv6 address. */
  private record Key(boolean ipv6, long bits) {}

  /** Why a handle was evicted. */
  public enum EvictionReason {
    /** Its key was at its cap and acquired a new handle. */
    KEY_CAP,
    /** It was the oldest held handle of all keys, given up in place of a new one. */
    OLDEST_OVERALL,
    /** Its IPv6 /64 was at its cap and acquired a new handle. */
    SOURCE_CAP,
    /** It was the oldest of the largest group: all handles together were at their cap. */
    LARGEST_GROUP,
    /** A shared budget needed room for a handle whose source or group held many already. */
    OWN_GROUP
  }

  /**
   * A handle that is no longer held because another one took its place; the caller should end it.
   */
  public record Eviction<H>(H handle, EvictionReason reason) {}

  /** A held handle, compared by identity. */
  private static final class Ref<H> {
    private final H handle;

    Ref(H handle) {
      this.handle = handle;
    }

    @Override
    public boolean equals(Object other) {
      return other instanceof Ref<?> ref && ref.handle == handle;
    }

    @Override
    public int hashCode() {
      return System.identityHashCode(handle);
    }
  }

  /** Where a held handle counts: its cap key and its source. */
  private record Held(Key key, SourceRateLimiter.Source source) {}

  private final int perIpv4;
  private final int perIpv6Slash64;
  private final int perIpv6Slash48;
  private final int total;

  /** Held handles per key, oldest first. Guarded by {@code this}. */
  private final Map<Key, ArrayDeque<H>> byKey = new HashMap<>();

  /**
   * Where every held handle counts, in the order the handles were acquired (oldest first, over all
   * keys). Guarded by {@code this}.
   */
  private final LinkedHashMap<Ref<H>, Held> heldOfHandle = new LinkedHashMap<>();

  /** Held handles per source. Guarded by {@code this}. */
  private final Map<SourceRateLimiter.Source, Integer> perSource = new HashMap<>();

  /** All evictions, for any reason. Guarded by {@code this}. */
  private long evicted;

  /** Evictions of the oldest handle overall. Guarded by {@code this}. */
  private long evictedOldestOverall;

  /**
   * A cap without a /64 level and without a total.
   *
   * @param perIpv4 handles one IPv4 address may hold at once; at least 1
   * @param perIpv6Slash48 handles all native IPv6 addresses of one /48 may hold at once; at least 1
   */
  public SourceConcurrencyCap(int perIpv4, int perIpv6Slash48) {
    this(perIpv4, Integer.MAX_VALUE, perIpv6Slash48, Integer.MAX_VALUE);
  }

  /**
   * @param perIpv4 handles one IPv4 address may hold at once; at least 1
   * @param perIpv6Slash64 handles one native IPv6 /64 may hold at once; at least 1
   * @param perIpv6Slash48 handles all native IPv6 addresses of one /48 may hold at once; at least 1
   * @param total handles all sources may hold at once; at least 1
   */
  public SourceConcurrencyCap(int perIpv4, int perIpv6Slash64, int perIpv6Slash48, int total) {
    if (perIpv4 < 1 || perIpv6Slash64 < 1 || perIpv6Slash48 < 1 || total < 1) {
      throw new IllegalArgumentException(
          "caps must be at least 1: " + List.of(perIpv4, perIpv6Slash64, perIpv6Slash48, total));
    }
    this.perIpv4 = perIpv4;
    this.perIpv6Slash64 = perIpv6Slash64;
    this.perIpv6Slash48 = perIpv6Slash48;
    this.total = total;
  }

  private static Held heldOf(InetAddress address) {
    SourceRateLimiter.Source source = SourceRateLimiter.sourceOf(address);
    Key key = source.ipv6() ? new Key(true, source.bits() >>> 16) : new Key(false, source.bits());
    return new Held(key, source);
  }

  private int capOf(Key key) {
    return key.ipv6() ? perIpv6Slash48 : perIpv4;
  }

  /** The cap that applies to {@code address}: the IPv4 cap or the /48 cap. */
  public int capOf(InetAddress address) {
    return capOf(heldOf(address).key());
  }

  /**
   * Records {@code handle} as held by the key of {@code address}. If a cap that applies to it is
   * full, one handle is no longer held and is returned; the caller should end it.
   *
   * @throws IllegalArgumentException if {@code handle} is already held
   * @return the evicted handle, or empty if there was room
   */
  public synchronized Optional<H> acquire(InetAddress address, H handle) {
    return acquire(address, handle, false).map(Eviction::handle);
  }

  /** Like {@link #acquire}, and tells why the evicted handle had to give way. */
  public synchronized Optional<Eviction<H>> acquireWithReason(InetAddress address, H handle) {
    return acquire(address, handle, false);
  }

  /**
   * Like {@link #acquire}, but always gives up one held handle for the new one: the oldest of the
   * same key if that key is at its cap, otherwise the oldest held handle of all keys. For a caller
   * whose shared budget is full. Atomic: no other call sees the state in between.
   *
   * @throws IllegalArgumentException if {@code handle} is already held
   * @return the evicted handle and why; empty only if no other handle was held
   */
  public synchronized Optional<Eviction<H>> acquireInPlaceOfOldest(InetAddress address, H handle) {
    return acquire(address, handle, true);
  }

  private Optional<Eviction<H>> acquire(InetAddress address, H handle, boolean inPlaceOfOldest) {
    Objects.requireNonNull(handle, "handle");
    if (heldOfHandle.containsKey(new Ref<>(handle))) {
      throw new IllegalArgumentException("handle is already held: " + handle);
    }
    Held held = heldOf(address);
    Eviction<H> eviction = null;
    if (held.key().ipv6() && perSource.getOrDefault(held.source(), 0) >= perIpv6Slash64) {
      eviction = new Eviction<>(oldestOf(held), EvictionReason.SOURCE_CAP);
    } else if (openHandlesOf(held.key()) >= capOf(held.key())) {
      eviction = new Eviction<>(byKey.get(held.key()).getFirst(), EvictionReason.KEY_CAP);
    } else if (heldOfHandle.size() >= total) {
      eviction = new Eviction<>(oldestOfLargestGroup(null), EvictionReason.LARGEST_GROUP);
    }
    if (eviction != null) {
      release(eviction.handle());
      evicted++;
    } else if (inPlaceOfOldest) {
      eviction =
          evictOldest().map(h -> new Eviction<>(h, EvictionReason.OLDEST_OVERALL)).orElse(null);
    }
    byKey.computeIfAbsent(held.key(), k -> new ArrayDeque<>()).addLast(handle);
    heldOfHandle.put(new Ref<>(handle), held);
    perSource.merge(held.source(), 1, Integer::sum);
    return Optional.ofNullable(eviction);
  }

  private int openHandlesOf(Key key) {
    ArrayDeque<H> held = byKey.get(key);
    return held == null ? 0 : held.size();
  }

  /** The oldest handle of the source of {@code held}, which holds at least one. */
  private H oldestOf(Held held) {
    for (H handle : byKey.get(held.key())) {
      if (heldOfHandle.get(new Ref<>(handle)).source().equals(held.source())) {
        return handle;
      }
    }
    throw new IllegalStateException("no handle of " + held.source());
  }

  /**
   * The handle that gives way when all together are too many, never {@code keep}; null if no other
   * one is held.
   */
  private H oldestOfLargestGroup(H keep) {
    H oldest = null;
    int mostOfKey = 0;
    int mostOfSource = 0;
    for (Map.Entry<Ref<H>, Held> entry : heldOfHandle.entrySet()) {
      int ofKey = openHandlesOf(entry.getValue().key());
      int ofSource = perSource.get(entry.getValue().source());
      // strictly more: on a tie the one seen first stays chosen, which is the oldest
      if (entry.getKey().handle != keep
          && (ofKey > mostOfKey || (ofKey == mostOfKey && ofSource > mostOfSource))) {
        oldest = entry.getKey().handle;
        mostOfKey = ofKey;
        mostOfSource = ofSource;
      }
    }
    return oldest;
  }

  /**
   * Gives up the oldest held handle of the largest group, as a full total cap does: it is no longer
   * held and is returned; the caller should end it.
   *
   * @param keep a handle that is not given up
   * @return the evicted handle, or empty if no other handle is held
   */
  public synchronized Optional<H> evictFromLargestGroup(H keep) {
    return evict(oldestOfLargestGroup(keep));
  }

  /**
   * Gives up one handle of the group of {@code address} (its IPv4 address or /48), if the group
   * holds enough of them: the oldest of the source of {@code address} if that source holds at least
   * {@code leastOfSource}, else, if the whole group holds at least {@code leastOfGroup}, the oldest
   * of the source with the most in it, on a tie the oldest of those. It is no longer held and is
   * returned; the caller should end it.
   *
   * @param keep a handle that is not given up and counts for neither number
   * @return the evicted handle, or empty if neither number is reached
   */
  public synchronized Optional<H> evictFromOwnGroup(
      InetAddress address, H keep, int leastOfSource, int leastOfGroup) {
    Held own = heldOf(address);
    // in the order of each source's oldest handle
    Map<SourceRateLimiter.Source, H> oldest = new LinkedHashMap<>();
    Map<SourceRateLimiter.Source, Integer> counts = new HashMap<>();
    int ofGroup = 0;
    for (H handle : byKey.getOrDefault(own.key(), new ArrayDeque<>())) {
      if (handle != keep) {
        SourceRateLimiter.Source source = heldOfHandle.get(new Ref<>(handle)).source();
        oldest.putIfAbsent(source, handle);
        counts.merge(source, 1, Integer::sum);
        ofGroup++;
      }
    }
    if (counts.getOrDefault(own.source(), 0) >= leastOfSource) {
      return evict(oldest.get(own.source()));
    }
    if (ofGroup < leastOfGroup) {
      return Optional.empty();
    }
    H ofLargest = null;
    int most = 0;
    for (Map.Entry<SourceRateLimiter.Source, H> entry : oldest.entrySet()) {
      if (counts.get(entry.getKey()) > most) {
        ofLargest = entry.getValue();
        most = counts.get(entry.getKey());
      }
    }
    return evict(ofLargest);
  }

  private Optional<H> evict(H handle) {
    if (handle != null) {
      release(handle);
      evicted++;
    }
    return Optional.ofNullable(handle);
  }

  /**
   * Gives up the oldest held handle of all keys: it is no longer held and is returned; the caller
   * should end it.
   *
   * @return the evicted handle, or empty if no handle is held
   */
  public synchronized Optional<H> evictOldest() {
    Iterator<Ref<H>> first = heldOfHandle.keySet().iterator();
    if (!first.hasNext()) {
      return Optional.empty();
    }
    H oldest = first.next().handle;
    release(oldest);
    evicted++;
    evictedOldestOverall++;
    return Optional.of(oldest);
  }

  /**
   * Ends {@code handle}'s hold. Idempotent.
   *
   * @return {@code true} if the handle was held; {@code false} if it was not (never acquired,
   *     already released or evicted), in which case nothing changes
   */
  public synchronized boolean release(H handle) {
    Held held = heldOfHandle.remove(new Ref<>(handle));
    if (held == null) {
      return false;
    }
    removeFromKey(held.key(), handle);
    perSource.merge(held.source(), -1, (count, one) -> count == 1 ? null : count - 1);
    return true;
  }

  /** Removes {@code handle} from the handles of {@code key} and drops the key once it is empty. */
  private void removeFromKey(Key key, H handle) {
    ArrayDeque<H> held = byKey.get(key);
    for (Iterator<H> it = held.iterator(); it.hasNext(); ) {
      if (it.next() == handle) {
        it.remove();
        break;
      }
    }
    if (held.isEmpty()) {
      byKey.remove(key);
    }
  }

  /** Handles held right now, over all keys. */
  public synchronized int openHandles() {
    return heldOfHandle.size();
  }

  /** Handles held right now by the key of {@code address}. */
  public synchronized int openHandles(InetAddress address) {
    return openHandlesOf(heldOf(address).key());
  }

  /** Keys that hold at least one handle right now; never more than {@link #openHandles()}. */
  public synchronized int trackedKeys() {
    return byKey.size();
  }

  /** How many handles have been evicted so far, for any reason. */
  public synchronized long evictedTotal() {
    return evicted;
  }

  /** How many of {@link #evictedTotal()} were the oldest handle overall. */
  public synchronized long evictedOldestOverallTotal() {
    return evictedOldestOverall;
  }
}
