package im.redpanda.ops;

import java.net.InetAddress;
import java.util.ArrayDeque;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.Iterator;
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
 * handle of the same key instead: the caller gets it back and ends it. A source that keeps its
 * handles open therefore only ever displaces its own oldest ones, never those of other keys, and a
 * new handle is never turned away.
 *
 * <p><b>Bounded bookkeeping.</b> Only held handles are stored, each once: the number of entries is
 * the number of open handles, and a key whose last handle is released is removed. Releasing a
 * handle that is not held (never acquired, already released, or evicted) does nothing, so a count
 * can neither go negative nor leak. Handles are compared by identity.
 *
 * <p><b>Threads.</b> Every method is {@code synchronized}; none calls out while holding the lock.
 * Acquire and release cost O(cap) for the key concerned.
 *
 * <p>Self-contained (JDK only) and free of policy: the numbers belong to the caller.
 *
 * @param <H> the handle type
 */
public final class SourceConcurrencyCap<H> {

  /** A cap key: an IPv4 address (32 bits) or the upper 48 bits of a native IPv6 address. */
  private record Key(boolean ipv6, long bits) {}

  private final int perIpv4;
  private final int perIpv6Slash48;

  /** Held handles per key, oldest first. Guarded by {@code this}. */
  private final Map<Key, ArrayDeque<H>> byKey = new HashMap<>();

  /** The key of every held handle. Guarded by {@code this}. */
  private final Map<H, Key> keyOfHandle = new IdentityHashMap<>();

  /** Guarded by {@code this}. */
  private long evicted;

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
    Objects.requireNonNull(handle, "handle");
    if (keyOfHandle.containsKey(handle)) {
      throw new IllegalArgumentException("handle is already held: " + handle);
    }
    Key key = keyOf(address);
    ArrayDeque<H> held = byKey.computeIfAbsent(key, k -> new ArrayDeque<>());
    H oldest = null;
    if (held.size() >= capOf(key)) {
      oldest = held.removeFirst();
      keyOfHandle.remove(oldest);
      evicted++;
    }
    held.addLast(handle);
    keyOfHandle.put(handle, key);
    return Optional.ofNullable(oldest);
  }

  /**
   * Ends {@code handle}'s hold. Idempotent.
   *
   * @return {@code true} if the handle was held; {@code false} if it was not (never acquired,
   *     already released or evicted), in which case nothing changes
   */
  public synchronized boolean release(H handle) {
    Key key = keyOfHandle.remove(handle);
    if (key == null) {
      return false;
    }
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
    return true;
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

  /** How many handles {@link #acquire} has evicted so far. */
  public synchronized long evictedTotal() {
    return evicted;
  }
}
