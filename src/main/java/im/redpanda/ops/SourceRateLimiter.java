package im.redpanda.ops;

import java.net.InetAddress;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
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
 * identifiers inside one /64 share a bucket. IPv6 addresses that carry an IPv4 address are that
 * IPv4 address: an IPv4-mapped address ({@code ::ffff:a.b.c.d}, what a dual-stack socket reports
 * for an IPv4 peer), a 6to4 address ({@code 2002:V4::/16}, the IPv4 address in bits 16 to 47) and a
 * Teredo address ({@code 2001:0::/32}, the client's IPv4 address inverted in bits 96 to 127).
 *
 * <p><b>Aggregate per /48.</b> A subscriber is often assigned a /56 or a /48 rather than a single
 * /64, so on top of its /64 bucket every native IPv6 source also needs a token from the bucket of
 * its /48, which has a larger capacity and refill rate ({@code aggregateCapacity}, {@code
 * aggregateRefillPerSecond}). A call is granted only if both buckets have a token, and then both
 * are charged; a refused call charges neither. IPv4 sources (including the IPv6 forms above) have
 * no aggregate.
 *
 * <p><b>Bounded bookkeeping.</b> At most {@code maxTrackedSources} source buckets and at most as
 * many /48 buckets are kept. A full bucket carries no information (a source seen for the first time
 * gets a full bucket too), so full buckets are dropped whenever room is needed; if that frees less
 * than a sixteenth of the table, the fullest of the others are dropped until a sixteenth is free
 * (on a tie the ones touched longest ago first). This policy never turns a new source away, so a
 * table full of other sources cannot lock out a legitimate one; and it never resets a bucket while
 * a fuller one is kept, so the depleted buckets of sources that use up their tokens are the last to
 * be forgotten. Making room refills and sorts the table once (O(n log n) for n = {@code
 * maxTrackedSources}), and because it frees a sixteenth of the table at once, the next n/16 new
 * sources find room without it: a stream of new sources costs O(log n) per source on average
 * instead of a scan of the whole table each.
 *
 * <p><b>Threads.</b> One short {@code synchronized} section per call. The clock is read outside the
 * lock.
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

  /** The answer of {@link #acquire(InetAddress)}. */
  public enum Decision {
    /** Every bucket concerned had a token; one was taken from each. */
    GRANTED,
    /** The bucket of the source itself (IPv4 address or IPv6 /64) was empty; nothing was taken. */
    REFUSED_SOURCE,
    /** The bucket of the /48 of an IPv6 source was empty; nothing was taken. */
    REFUSED_AGGREGATE
  }

  private static final long NANOS_PER_SECOND = 1_000_000_000L;

  /**
   * How far {@link #charge} may take a bucket below zero. Without a debt a charge would be lost on
   * a source that uses up every token as soon as it is back.
   */
  private static final int MAX_CHARGE_DEBT = 8;

  /** Making room in a full table frees at least this fraction (1/n) of it at once. */
  private static final int EVICTION_BATCH_DIVISOR = 16;

  private final LongSupplier nanoClock;

  /** Buckets per source (IPv4 address or IPv6 /64). Guarded by {@code this}. */
  private final Table<Source> sources;

  /** Buckets per IPv6 /48, keyed by the upper 48 bits. Guarded by {@code this}. */
  private final Table<Long> aggregates;

  /** Guarded by {@code this}. */
  private long rejected;

  private static final class Bucket {
    double tokens;

    /** Clock reading the tokens were last brought up to date at. */
    long refilledAt;

    /** Clock reading of the last {@link #tryAcquire} for this key; the tie-break on eviction. */
    long lastSeen;

    Bucket(double tokens, long now) {
      this.tokens = tokens;
      this.refilledAt = now;
      this.lastSeen = now;
    }
  }

  /** Fullest first; on a tie the one touched longest ago first. */
  private static final Comparator<Bucket> FULLEST_FIRST =
      Comparator.comparingDouble((Bucket bucket) -> bucket.tokens)
          .reversed()
          .thenComparingLong(bucket -> bucket.lastSeen);

  /** A bounded map of buckets with one capacity and refill rate; see the class comment. */
  private static final class Table<K> {
    private final double capacity;
    private final double refillPerNano;
    private final int maxSize;
    private final Map<K, Bucket> buckets = new HashMap<>();

    Table(double capacity, double refillPerSecond, int maxSize) {
      this.capacity = capacity;
      this.refillPerNano = refillPerSecond / NANOS_PER_SECOND;
      this.maxSize = maxSize;
    }

    /** The up-to-date bucket of {@code key}, a full new one if it had none. */
    Bucket bucketFor(K key, long now) {
      Bucket bucket = buckets.get(key);
      if (bucket == null) {
        if (buckets.size() >= maxSize) {
          makeRoom(now);
        }
        bucket = new Bucket(capacity, now);
        buckets.put(key, bucket);
      } else {
        refill(bucket, now);
        bucket.lastSeen = now;
      }
      return bucket;
    }

    int size() {
      return buckets.size();
    }

    /**
     * Drops every full bucket, and then the fullest others until at least a sixteenth of the table
     * (at least one bucket) is free.
     */
    private void makeRoom(long now) {
      int toDrop = Math.max(1, maxSize / EVICTION_BATCH_DIVISOR);
      List<Map.Entry<K, Bucket>> candidates = new ArrayList<>(buckets.size());
      Iterator<Map.Entry<K, Bucket>> it = buckets.entrySet().iterator();
      while (it.hasNext()) {
        Map.Entry<K, Bucket> entry = it.next();
        Bucket bucket = entry.getValue();
        refill(bucket, now);
        if (bucket.tokens >= capacity) {
          it.remove();
          toDrop--;
        } else {
          candidates.add(entry);
        }
      }
      if (toDrop <= 0) {
        return;
      }
      candidates.sort(Map.Entry.comparingByValue(FULLEST_FIRST));
      for (int i = 0; i < toDrop && i < candidates.size(); i++) {
        buckets.remove(candidates.get(i).getKey());
      }
    }

    private void refill(Bucket bucket, long now) {
      long elapsed = now - bucket.refilledAt;
      if (elapsed > 0) {
        bucket.tokens = Math.min(capacity, bucket.tokens + elapsed * refillPerNano);
        bucket.refilledAt = now;
      }
    }
  }

  /**
   * A limiter whose /48 aggregate has four times the capacity and four times the refill rate of a
   * source.
   *
   * @param capacity tokens a source may spend at once (the burst); at least 1
   * @param refillPerSecond tokens a source gets back per second; greater than 0
   * @param maxTrackedSources upper bound on the number of source buckets kept, and separately on
   *     the number of /48 buckets kept; at least 1
   * @param nanoClock a monotonic clock in nanoseconds, {@code System::nanoTime} in production
   */
  public SourceRateLimiter(
      double capacity, double refillPerSecond, int maxTrackedSources, LongSupplier nanoClock) {
    this(
        capacity, refillPerSecond, 4 * capacity, 4 * refillPerSecond, maxTrackedSources, nanoClock);
  }

  /**
   * @param capacity tokens a source may spend at once (the burst); at least 1
   * @param refillPerSecond tokens a source gets back per second; greater than 0
   * @param aggregateCapacity tokens all IPv6 sources of one /48 may spend at once; at least 1
   * @param aggregateRefillPerSecond tokens one /48 gets back per second; greater than 0
   * @param maxTrackedSources upper bound on the number of source buckets kept, and separately on
   *     the number of /48 buckets kept; at least 1
   * @param nanoClock a monotonic clock in nanoseconds, {@code System::nanoTime} in production
   */
  public SourceRateLimiter(
      double capacity,
      double refillPerSecond,
      double aggregateCapacity,
      double aggregateRefillPerSecond,
      int maxTrackedSources,
      LongSupplier nanoClock) {
    requireCapacity("capacity", capacity);
    requireRate("refillPerSecond", refillPerSecond);
    requireCapacity("aggregateCapacity", aggregateCapacity);
    requireRate("aggregateRefillPerSecond", aggregateRefillPerSecond);
    if (maxTrackedSources < 1) {
      throw new IllegalArgumentException(
          "maxTrackedSources must be at least 1: " + maxTrackedSources);
    }
    this.sources = new Table<>(capacity, refillPerSecond, maxTrackedSources);
    this.aggregates = new Table<>(aggregateCapacity, aggregateRefillPerSecond, maxTrackedSources);
    this.nanoClock = Objects.requireNonNull(nanoClock, "nanoClock");
  }

  private static void requireCapacity(String name, double value) {
    if (!(value >= 1)) {
      throw new IllegalArgumentException(name + " must be at least 1: " + value);
    }
  }

  private static void requireRate(String name, double value) {
    if (!(value > 0) || Double.isInfinite(value)) {
      throw new IllegalArgumentException(name + " must be positive: " + value);
    }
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
    if (bytes[0] == 0x20 && bytes[1] == 0x02) { // 6to4, 2002::/16
      return new Source(false, readLong(bytes, 2, 4));
    }
    if (bytes[0] == 0x20 && bytes[1] == 0x01 && bytes[2] == 0 && bytes[3] == 0) { // Teredo
      return new Source(false, readLong(bytes, 12, 4) ^ 0xffff_ffffL);
    }
    return new Source(true, readLong(bytes, 0, 8));
  }

  /**
   * The /48 of {@code address} as text ({@code 2001:db8:1::/48}) if it is a native IPv6 source, the
   * only kind with an aggregate; otherwise its source as {@link #sourceOf} gives it.
   */
  public static String aggregateOf(InetAddress address) {
    Source source = sourceOf(address);
    if (!source.ipv6()) {
      return source.toString();
    }
    long bits = source.bits();
    return Long.toHexString((bits >>> 48) & 0xffff)
        + ":"
        + Long.toHexString((bits >>> 32) & 0xffff)
        + ":"
        + Long.toHexString((bits >>> 16) & 0xffff)
        + "::/48";
  }

  /**
   * Takes one token from the bucket of {@code address}'s source and, for a native IPv6 source, one
   * from the bucket of its /48.
   *
   * @return {@code true} if every bucket concerned had a token left and the caller may go ahead;
   *     {@code false} if the source or its /48 is over its limit (then no token is taken)
   */
  public boolean tryAcquire(InetAddress address) {
    return acquire(address) == Decision.GRANTED;
  }

  /**
   * Like {@link #tryAcquire(InetAddress)}, and tells which level refused: the /48 aggregate is
   * asked first, so {@link Decision#REFUSED_AGGREGATE} means the /48 was out of tokens whatever the
   * source's own bucket held.
   */
  public Decision acquire(InetAddress address) {
    Source source = sourceOf(address);
    long now = nanoClock.getAsLong();
    synchronized (this) {
      Bucket aggregate = null;
      if (source.ipv6()) {
        aggregate = aggregates.bucketFor(source.bits() >>> 16, now);
        if (aggregate.tokens < 1) {
          rejected++;
          return Decision.REFUSED_AGGREGATE;
        }
      }
      Bucket bucket = sources.bucketFor(source, now);
      if (bucket.tokens < 1) {
        rejected++;
        return Decision.REFUSED_SOURCE;
      }
      bucket.tokens -= 1;
      if (aggregate != null) {
        aggregate.tokens -= 1;
      }
      return Decision.GRANTED;
    }
  }

  /**
   * Takes one token from the bucket of {@code address}'s source and, for a native IPv6 source, from
   * the bucket of its /48, down to a debt of {@link #MAX_CHARGE_DEBT} tokens. For work that turned
   * out to be more expensive for this side than the token it was granted with.
   */
  public void charge(InetAddress address) {
    Source source = sourceOf(address);
    long now = nanoClock.getAsLong();
    synchronized (this) {
      if (source.ipv6()) {
        take(aggregates.bucketFor(source.bits() >>> 16, now));
      }
      take(sources.bucketFor(source, now));
    }
  }

  private static void take(Bucket bucket) {
    bucket.tokens = Math.max(-MAX_CHARGE_DEBT, bucket.tokens - 1);
  }

  /** Number of source buckets kept right now; never more than {@code maxTrackedSources}. */
  public synchronized int trackedSources() {
    return sources.size();
  }

  /** Number of /48 buckets kept right now; never more than {@code maxTrackedSources}. */
  public synchronized int trackedAggregates() {
    return aggregates.size();
  }

  /**
   * How many calls of {@link #tryAcquire(InetAddress)} answered {@code false} (or of {@link
   * #acquire(InetAddress)} anything but {@link Decision#GRANTED}) so far.
   */
  public synchronized long rejectedTotal() {
    return rejected;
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
