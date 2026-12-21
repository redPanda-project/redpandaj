package im.redpanda.ops;

import java.net.InetAddress;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.Objects;
import java.util.function.LongSupplier;

/**
 * A token bucket per source address: each source may spend up to {@code capacity} tokens at once
 * and gets {@code refillPerSecond} tokens back per second, up to {@code capacity} again. Callers
 * ask {@link #tryAcquire(InetAddress)} before doing work on behalf of a source and skip the work
 * when it answers {@code false}.
 *
 * <p><b>Source.</b> An IPv4 address is one source (its full /32). An IPv6 address is grouped by its
 * /64 prefix, the smallest block a single subscriber is normally assigned, so the interface
 * identifiers inside one /64 share a bucket. An IPv4-mapped IPv6 address ({@code ::ffff:a.b.c.d},
 * what a dual-stack socket reports for an IPv4 peer) is the IPv4 address it carries.
 *
 * <p><b>Bounded bookkeeping.</b> At most {@code maxTrackedSources} buckets are kept. A full bucket
 * carries no information (a source seen for the first time gets a full bucket too), so full buckets
 * are dropped whenever room is needed. If none is full, the <em>fullest</em> bucket is dropped (on
 * a tie the one touched longest ago). This policy never turns a new source away, so a table full of
 * other sources cannot lock out a legitimate one; and it never resets a bucket while a fuller one
 * exists, so the depleted buckets of sources that use up their tokens are the last to be forgotten,
 * and dropping a bucket hands its source at most the tokens the fullest bucket was missing. Making
 * room scans the table once (O({@code maxTrackedSources})) and only happens when a source without a
 * bucket arrives at a full table; it also drops every other full bucket on the way, so the next new
 * sources usually find room without a scan.
 *
 * <p><b>Threads.</b> One short {@code synchronized} section per call; no allocation besides the
 * bucket of a new source. The clock is read outside the lock.
 *
 * <p>Self-contained (JDK only) and free of policy: the numbers belong to the caller, so that every
 * place that limits per source keeps its own named constants next to the work it protects.
 */
public final class SourceRateLimiter {

  /** A bucket key: the IPv4 address, or the /64 prefix of an IPv6 address. */
  public record Source(boolean ipv6, long bits) {

    @Override
    public String toString() {
      if (!ipv6) {
        return ((bits >>> 24) & 0xff)
            + "."
            + ((bits >>> 16) & 0xff)
            + "."
            + ((bits >>> 8) & 0xff)
            + "."
            + (bits & 0xff);
      }
      return Long.toHexString((bits >>> 48) & 0xffff)
          + ":"
          + Long.toHexString((bits >>> 32) & 0xffff)
          + ":"
          + Long.toHexString((bits >>> 16) & 0xffff)
          + ":"
          + Long.toHexString(bits & 0xffff)
          + "::/64";
    }
  }

  private static final long NANOS_PER_SECOND = 1_000_000_000L;

  private final double capacity;
  private final double refillPerNano;
  private final int maxTrackedSources;
  private final LongSupplier nanoClock;

  /** Guarded by {@code this}. */
  private final Map<Source, Bucket> buckets = new HashMap<>();

  /** Guarded by {@code this}. */
  private long rejected;

  private static final class Bucket {
    double tokens;

    /** Clock reading the tokens were last brought up to date at. */
    long refilledAt;

    /** Clock reading of the last {@link #tryAcquire} for this source; the tie-break on eviction. */
    long lastSeen;

    Bucket(double tokens, long now) {
      this.tokens = tokens;
      this.refilledAt = now;
      this.lastSeen = now;
    }
  }

  /**
   * @param capacity tokens a source may spend at once (the burst); at least 1
   * @param refillPerSecond tokens a source gets back per second; greater than 0
   * @param maxTrackedSources upper bound on the number of buckets kept; at least 1
   * @param nanoClock a monotonic clock in nanoseconds, {@code System::nanoTime} in production
   */
  public SourceRateLimiter(
      double capacity, double refillPerSecond, int maxTrackedSources, LongSupplier nanoClock) {
    if (!(capacity >= 1)) {
      throw new IllegalArgumentException("capacity must be at least 1: " + capacity);
    }
    if (!(refillPerSecond > 0) || Double.isInfinite(refillPerSecond)) {
      throw new IllegalArgumentException("refillPerSecond must be positive: " + refillPerSecond);
    }
    if (maxTrackedSources < 1) {
      throw new IllegalArgumentException(
          "maxTrackedSources must be at least 1: " + maxTrackedSources);
    }
    this.capacity = capacity;
    this.refillPerNano = refillPerSecond / NANOS_PER_SECOND;
    this.maxTrackedSources = maxTrackedSources;
    this.nanoClock = Objects.requireNonNull(nanoClock, "nanoClock");
  }

  /** The bucket key of {@code address}; see the class comment. */
  public static Source sourceOf(InetAddress address) {
    byte[] bytes = address.getAddress();
    if (bytes.length == 4) {
      return new Source(false, readLong(bytes, 0, 4));
    }
    if (isIpv4Mapped(bytes)) {
      return new Source(false, readLong(bytes, 12, 4));
    }
    return new Source(true, readLong(bytes, 0, 8));
  }

  /**
   * Takes one token from the bucket of {@code address}'s source.
   *
   * @return {@code true} if the source had a token left and the caller may go ahead; {@code false}
   *     if the source is over its limit
   */
  public boolean tryAcquire(InetAddress address) {
    Source source = sourceOf(address);
    long now = nanoClock.getAsLong();
    synchronized (this) {
      Bucket bucket = buckets.get(source);
      if (bucket == null) {
        if (buckets.size() >= maxTrackedSources) {
          makeRoom(now);
        }
        bucket = new Bucket(capacity, now);
        buckets.put(source, bucket);
      } else {
        refill(bucket, now);
        bucket.lastSeen = now;
      }
      if (bucket.tokens >= 1) {
        bucket.tokens -= 1;
        return true;
      }
      rejected++;
      return false;
    }
  }

  /** Number of buckets kept right now; never more than {@code maxTrackedSources}. */
  public synchronized int trackedSources() {
    return buckets.size();
  }

  /** How many calls of {@link #tryAcquire(InetAddress)} answered {@code false} so far. */
  public synchronized long rejectedTotal() {
    return rejected;
  }

  /** Drops every full bucket, or else the fullest one (on a tie the one touched longest ago). */
  private void makeRoom(long now) {
    Source fullest = null;
    Bucket fullestBucket = null;
    Iterator<Map.Entry<Source, Bucket>> it = buckets.entrySet().iterator();
    boolean removedAny = false;
    while (it.hasNext()) {
      Map.Entry<Source, Bucket> entry = it.next();
      Bucket bucket = entry.getValue();
      refill(bucket, now);
      if (bucket.tokens >= capacity) {
        it.remove();
        removedAny = true;
      } else if (fullestBucket == null
          || bucket.tokens > fullestBucket.tokens
          || (bucket.tokens == fullestBucket.tokens && bucket.lastSeen < fullestBucket.lastSeen)) {
        fullest = entry.getKey();
        fullestBucket = bucket;
      }
    }
    if (!removedAny && fullest != null) {
      buckets.remove(fullest);
    }
  }

  private void refill(Bucket bucket, long now) {
    long elapsed = now - bucket.refilledAt;
    if (elapsed > 0) {
      bucket.tokens = Math.min(capacity, bucket.tokens + elapsed * refillPerNano);
      bucket.refilledAt = now;
    }
  }

  private static boolean isIpv4Mapped(byte[] bytes) {
    for (int i = 0; i < 10; i++) {
      if (bytes[i] != 0) {
        return false;
      }
    }
    return bytes[10] == (byte) 0xff && bytes[11] == (byte) 0xff;
  }

  private static long readLong(byte[] bytes, int offset, int length) {
    long value = 0;
    for (int i = offset; i < offset + length; i++) {
      value = (value << 8) | (bytes[i] & 0xffL);
    }
    return value;
  }
}
