package im.redpanda.ops;

import java.net.InetAddress;
import java.util.ArrayDeque;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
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
 * Acquire, release and eviction cost O(cap) for the key concerned.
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
    OLDEST_OVERALL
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

  private final int perIpv4;
  private final int perIpv6Slash48;

  /** Held handles per key, oldest first. Guarded by {@code this}. */
  private final Map<Key, ArrayDeque<H>> byKey = new HashMap<>();

  /**
   * The key of every held handle, in the order the handles were acquired (oldest first, over all
   * keys). Guarded by {@code this}.
   */
  private final LinkedHashMap<Ref<H>, Key> keyOfHandle = new LinkedHashMap<>();

  /** All evictions, for either reason. Guarded by {@code this}. */
  private long evicted;

  /** Evictions of the oldest handle overall. Guarded by {@code this}. */
  private long evictedOldestOverall;

  /**
   * @param perIpv4 handles one IPv4 address may hold at once; at least 1
   * @param perIpv6Slash48 handles all native IPv6 addresses of one /48 may hold at once; at least 1
   */
  public SourceConcurrencyCap(int perIpv4, int perIpv6Slash48) {
    if (perIpv4 < 1 || perIpv6Slash48 < 1) {
      throw new IllegalArgumentException(
          "caps must be at least 1: " + perIpv4 + ", " + perIpv6Slash48);
    }
    this.perIpv4 = perIpv4;
    this.perIpv6Slash48 = perIpv6Slash48;
  }

  private static Key keyOf(InetAddress address) {
    SourceRateLimiter.Source source = SourceRateLimiter.sourceOf(address);
    return source.ipv6() ? new Key(true, source.bits() >>> 16) : new Key(false, source.bits());
  }

  private int capOf(Key key) {
    return key.ipv6() ? perIpv6Slash48 : perIpv4;
  }

  /** The cap that applies to {@code address}: the IPv4 cap or the /48 cap. */
  public int capOf(InetAddress address) {
    return capOf(keyOf(address));
  }

  /**
   * Records {@code handle} as held by the key of {@code address}. If that key already held its cap,
   * its oldest handle is no longer held and is returned; the caller should end it.
   *
   * @throws IllegalArgumentException if {@code handle} is already held
   * @return the evicted handle, or empty if the key had room
   */
  public synchronized Optional<H> acquire(InetAddress address, H handle) {
    return acquire(address, handle, false).map(Eviction::handle);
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
    if (keyOfHandle.containsKey(new Ref<>(handle))) {
      throw new IllegalArgumentException("handle is already held: " + handle);
    }
    Key key = keyOf(address);
    ArrayDeque<H> heldByKey = byKey.get(key);
    Eviction<H> eviction = null;
    if (heldByKey != null && heldByKey.size() >= capOf(key)) {
      H oldest = heldByKey.removeFirst();
      keyOfHandle.remove(new Ref<>(oldest));
      evicted++;
      eviction = new Eviction<>(oldest, EvictionReason.KEY_CAP);
    } else if (inPlaceOfOldest) {
      eviction =
          evictOldest().map(h -> new Eviction<>(h, EvictionReason.OLDEST_OVERALL)).orElse(null);
    }
    byKey.computeIfAbsent(key, k -> new ArrayDeque<>()).addLast(handle);
    keyOfHandle.put(new Ref<>(handle), key);
    return Optional.ofNullable(eviction);
  }

  /**
   * Gives up the oldest held handle of all keys: it is no longer held and is returned; the caller
   * should end it.
   *
   * @return the evicted handle, or empty if no handle is held
   */
  public synchronized Optional<H> evictOldest() {
    Iterator<Map.Entry<Ref<H>, Key>> first = keyOfHandle.entrySet().iterator();
    if (!first.hasNext()) {
      return Optional.empty();
    }
    Map.Entry<Ref<H>, Key> oldest = first.next();
    first.remove();
    removeFromKey(oldest.getValue(), oldest.getKey().handle);
    evicted++;
    evictedOldestOverall++;
    return Optional.of(oldest.getKey().handle);
  }

  /**
   * Ends {@code handle}'s hold. Idempotent.
   *
   * @return {@code true} if the handle was held; {@code false} if it was not (never acquired,
   *     already released or evicted), in which case nothing changes
   */
  public synchronized boolean release(H handle) {
    Key key = keyOfHandle.remove(new Ref<>(handle));
    if (key == null) {
      return false;
    }
    removeFromKey(key, handle);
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
    return keyOfHandle.size();
  }

  /** Handles held right now by the key of {@code address}. */
  public synchronized int openHandles(InetAddress address) {
    ArrayDeque<H> held = byKey.get(keyOf(address));
    return held == null ? 0 : held.size();
  }

  /** Keys that hold at least one handle right now; never more than {@link #openHandles()}. */
  public synchronized int trackedKeys() {
    return byKey.size();
  }

  /** How many handles have been evicted so far, for either reason. */
  public synchronized long evictedTotal() {
    return evicted;
  }

  /** How many of {@link #evictedTotal()} were the oldest handle overall. */
  public synchronized long evictedOldestOverallTotal() {
    return evictedOldestOverall;
  }
}
