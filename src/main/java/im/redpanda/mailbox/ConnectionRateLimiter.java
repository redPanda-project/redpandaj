package im.redpanda.mailbox;

import im.redpanda.transport.Peer;
import java.util.Map;
import java.util.WeakHashMap;
import java.util.function.LongSupplier;

/**
 * A token bucket per connection (T211): each {@link Peer} may spend up to {@code capacity} tokens
 * at once and gets {@code refillPerSecond} tokens back per second, up to {@code capacity} again. A
 * connection seen for the first time starts with a full bucket.
 *
 * <p><b>Bounded bookkeeping.</b> The buckets live in a {@link WeakHashMap} keyed by the {@code
 * Peer} object (identity, {@code Peer} does not override {@code equals}), like the register window
 * of {@link OutboundService}: one entry per {@code Peer} object that sent a request, and the entry
 * goes away with that object. How long a bucket lasts therefore depends on the protocol. On
 * protocol 23 a {@code Peer} object stands for a peer identity: the peer list keeps it after a
 * disconnect and reuses it when the same identity connects again, so a reconnect does not reset the
 * bucket. On protocol 24 every connection has a {@code Peer} object of its own for what it asks, so
 * a reconnect starts with a full bucket; limits per source address are not affected by that. The
 * state is kept here rather than on {@code Peer} so the transport layer holds no mailbox state.
 *
 * <p><b>Threads.</b> One short {@code synchronized} section per call; the clock is read outside it.
 */
final class ConnectionRateLimiter {

  private static final double NANOS_PER_SECOND = 1_000_000_000d;

  private final double capacity;
  private final double refillPerSecond;
  private final LongSupplier nanoClock;

  /** Guarded by {@code this}. The values never reference their key, so the keys stay weak. */
  private final Map<Peer, Bucket> buckets = new WeakHashMap<>();

  private static final class Bucket {
    double tokens;
    long refilledAt;

    Bucket(double tokens, long now) {
      this.tokens = tokens;
      this.refilledAt = now;
    }
  }

  /**
   * @param capacity tokens a connection may spend at once; at least 1
   * @param refillPerSecond tokens a connection gets back per second; greater than 0
   * @param nanoClock a monotonic clock in nanoseconds, {@code System::nanoTime} in production
   */
  ConnectionRateLimiter(double capacity, double refillPerSecond, LongSupplier nanoClock) {
    if (!(capacity >= 1)) {
      throw new IllegalArgumentException("capacity must be at least 1: " + capacity);
    }
    if (!(refillPerSecond > 0) || Double.isInfinite(refillPerSecond)) {
      throw new IllegalArgumentException("refillPerSecond must be positive: " + refillPerSecond);
    }
    this.capacity = capacity;
    this.refillPerSecond = refillPerSecond;
    this.nanoClock = nanoClock;
  }

  /**
   * Takes one token from the bucket of {@code peer}.
   *
   * @return {@code true} if the bucket had a token left and the caller may go ahead; {@code false}
   *     if the connection is over its limit (then no token is taken)
   */
  boolean tryAcquire(Peer peer) {
    long now = nanoClock.getAsLong();
    synchronized (this) {
      Bucket bucket = buckets.get(peer);
      if (bucket == null) {
        bucket = new Bucket(capacity, now);
        buckets.put(peer, bucket);
      } else {
        long elapsed = now - bucket.refilledAt;
        if (elapsed > 0) {
          bucket.tokens =
              Math.min(capacity, bucket.tokens + elapsed * refillPerSecond / NANOS_PER_SECOND);
          bucket.refilledAt = now;
        }
      }
      if (bucket.tokens < 1) {
        return false;
      }
      bucket.tokens -= 1;
      return true;
    }
  }

  /** Number of connections a bucket is kept for right now (for tests). */
  synchronized int trackedConnections() {
    return buckets.size();
  }
}
