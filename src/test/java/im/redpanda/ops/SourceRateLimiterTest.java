package im.redpanda.ops;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.net.Inet6Address;
import java.net.InetAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

class SourceRateLimiterTest {

  private static final long SECOND = 1_000_000_000L;

  private final AtomicLong clock = new AtomicLong(42 * SECOND);

  private SourceRateLimiter limiter(double capacity, double refillPerSecond, int maxTracked) {
    return new SourceRateLimiter(capacity, refillPerSecond, maxTracked, clock::get);
  }

  private static InetAddress ip(String literal) throws Exception {
    return InetAddress.getByName(literal);
  }

  private static int acquireUntilRejected(SourceRateLimiter limiter, InetAddress source) {
    int granted = 0;
    while (limiter.tryAcquire(source)) {
      granted++;
      if (granted > 1_000_000) {
        throw new AssertionError("never rejected");
      }
    }
    return granted;
  }

  @Test
  void anIpv4SourceGetsItsBurstAndThenIsRejected() throws Exception {
    SourceRateLimiter limiter = limiter(5, 1, 16);

    assertThat(acquireUntilRejected(limiter, ip("192.0.2.1"))).isEqualTo(5);
    assertThat(limiter.tryAcquire(ip("192.0.2.1"))).isFalse();
    assertThat(limiter.rejectedTotal()).isEqualTo(2);
  }

  @Test
  void ipv4SourcesAreLimitedPerFullAddress() throws Exception {
    SourceRateLimiter limiter = limiter(3, 1, 16);

    acquireUntilRejected(limiter, ip("192.0.2.1"));

    assertThat(limiter.tryAcquire(ip("192.0.2.2"))).isTrue();
    assertThat(limiter.tryAcquire(ip("198.51.100.1"))).isTrue();
  }

  @Test
  void ipv6SourcesShareOneBucketPerSlash64() throws Exception {
    SourceRateLimiter limiter = limiter(4, 1, 16);

    assertThat(limiter.tryAcquire(ip("2001:db8:1:2::1"))).isTrue();
    assertThat(limiter.tryAcquire(ip("2001:db8:1:2::2"))).isTrue();
    assertThat(limiter.tryAcquire(ip("2001:db8:1:2:ffff:ffff:ffff:ffff"))).isTrue();
    assertThat(limiter.tryAcquire(ip("2001:db8:1:2:1234::"))).isTrue();
    assertThat(limiter.tryAcquire(ip("2001:db8:1:2::99"))).isFalse();

    // the neighbouring /64 has a bucket of its own
    assertThat(limiter.tryAcquire(ip("2001:db8:1:3::1"))).isTrue();
    assertThat(limiter.trackedSources()).isEqualTo(2);
  }

  @Test
  void sourceKeysNameTheAddressOrThePrefix() throws Exception {
    assertThat(SourceRateLimiter.sourceOf(ip("192.0.2.200"))).hasToString("192.0.2.200");
    assertThat(SourceRateLimiter.sourceOf(ip("2001:db8:a:b:c:d:e:f")))
        .hasToString("2001:db8:a:b::/64");
    assertThat(SourceRateLimiter.sourceOf(ip("::1"))).hasToString("0:0:0:0::/64");
  }

  @Test
  void anIpv4MappedIpv6AddressIsTheIpv4Address() throws Exception {
    byte[] mapped = {0, 0, 0, 0, 0, 0, 0, 0, 0, 0, (byte) 0xff, (byte) 0xff, (byte) 192, 0, 2, 7};
    InetAddress asIpv6 = Inet6Address.getByAddress(null, mapped, -1);
    assertThat(asIpv6).isInstanceOf(Inet6Address.class);

    assertThat(SourceRateLimiter.sourceOf(asIpv6))
        .isEqualTo(SourceRateLimiter.sourceOf(ip("192.0.2.7")));

    SourceRateLimiter limiter = limiter(2, 1, 16);
    assertThat(limiter.tryAcquire(ip("192.0.2.7"))).isTrue();
    assertThat(limiter.tryAcquire(asIpv6)).isTrue();
    assertThat(limiter.tryAcquire(ip("192.0.2.7"))).isFalse();
    assertThat(limiter.tryAcquire(asIpv6)).isFalse();
    assertThat(limiter.trackedSources()).isEqualTo(1);
  }

  @Test
  void anIpv4AddressAndAnIpv6PrefixWithTheSameBitsAreDifferentSources() throws Exception {
    // ::c000:207 has the bits of 192.0.2.7 in its low half, 0::/64 in its prefix
    assertThat(SourceRateLimiter.sourceOf(ip("192.0.2.7")))
        .isNotEqualTo(SourceRateLimiter.sourceOf(ip("0:0:0:0:0:0:c000:207")));
  }

  @Test
  void tokensComeBackAtTheRefillRate() throws Exception {
    SourceRateLimiter limiter = limiter(10, 2, 16);
    InetAddress source = ip("192.0.2.1");
    acquireUntilRejected(limiter, source);

    clock.addAndGet(SECOND / 2); // one token
    assertThat(limiter.tryAcquire(source)).isTrue();
    assertThat(limiter.tryAcquire(source)).isFalse();

    clock.addAndGet(3 * SECOND); // six tokens
    assertThat(acquireUntilRejected(limiter, source)).isEqualTo(6);
  }

  @Test
  void refillStopsAtTheCapacity() throws Exception {
    SourceRateLimiter limiter = limiter(5, 100, 16);
    InetAddress source = ip("192.0.2.1");
    assertThat(limiter.tryAcquire(source)).isTrue();

    clock.addAndGet(3600 * SECOND);

    assertThat(acquireUntilRejected(limiter, source)).isEqualTo(5);
  }

  @Test
  void aClockThatGoesBackwardsGivesNoTokens() throws Exception {
    SourceRateLimiter limiter = limiter(2, 1, 16);
    InetAddress source = ip("192.0.2.1");
    acquireUntilRejected(limiter, source);

    clock.addAndGet(-10 * SECOND);

    assertThat(limiter.tryAcquire(source)).isFalse();
  }

  @Test
  void theNumberOfTrackedSourcesStaysBounded() throws Exception {
    SourceRateLimiter limiter = limiter(3, 1, 8);

    for (int i = 0; i < 1000; i++) {
      limiter.tryAcquire(ip("10.0." + (i / 256) + "." + (i % 256)));
      assertThat(limiter.trackedSources()).isLessThanOrEqualTo(8);
    }
    for (int i = 0; i < 1000; i++) {
      limiter.tryAcquire(ip("2001:db8:" + Integer.toHexString(i) + "::1"));
      assertThat(limiter.trackedSources()).isLessThanOrEqualTo(8);
    }
  }

  @Test
  void aFullTableDropsFullBucketsFirst() throws Exception {
    SourceRateLimiter limiter = limiter(4, 1, 3);
    InetAddress depleted = ip("192.0.2.1");
    acquireUntilRejected(limiter, depleted);
    limiter.tryAcquire(ip("192.0.2.2"));
    limiter.tryAcquire(ip("192.0.2.3"));

    // both one-token buckets are full again after a second, the depleted one is not
    clock.addAndGet(SECOND);
    assertThat(limiter.tryAcquire(ip("192.0.2.4"))).isTrue();

    assertThat(limiter.trackedSources()).isEqualTo(2);
    assertThat(limiter.tryAcquire(depleted)).isTrue(); // the one token of the second that passed
    assertThat(limiter.tryAcquire(depleted)).isFalse();
  }

  @Test
  void aFullTableWithoutFullBucketsDropsTheFullestAndKeepsTheDepletedOnes() throws Exception {
    SourceRateLimiter limiter = limiter(10, 1, 3);
    InetAddress depletedA = ip("192.0.2.1");
    InetAddress depletedB = ip("192.0.2.2");
    InetAddress barelyUsed = ip("192.0.2.3");
    acquireUntilRejected(limiter, depletedA);
    acquireUntilRejected(limiter, depletedB);
    limiter.tryAcquire(barelyUsed);

    // a new source is never turned away for lack of room
    assertThat(limiter.tryAcquire(ip("192.0.2.4"))).isTrue();

    assertThat(limiter.trackedSources()).isEqualTo(3);
    assertThat(limiter.tryAcquire(depletedA)).isFalse();
    assertThat(limiter.tryAcquire(depletedB)).isFalse();
  }

  @Test
  void manyNewSourcesDoNotResetADepletedBucket() throws Exception {
    SourceRateLimiter limiter = limiter(5, 0.001, 16);
    InetAddress depleted = ip("192.0.2.1");
    acquireUntilRejected(limiter, depleted);

    for (int i = 0; i < 10_000; i++) {
      limiter.tryAcquire(ip("2001:db8:" + Integer.toHexString(i) + "::1"));
    }

    assertThat(limiter.tryAcquire(depleted)).isFalse();
  }

  @Test
  void concurrentCallersNeverGetMoreThanTheBurstOfOneSource() throws Exception {
    int capacity = 500;
    SourceRateLimiter limiter = limiter(capacity, 1, 64);
    InetAddress shared = ip("192.0.2.1");
    int threads = 8;
    int callsPerThread = 5_000;
    AtomicInteger granted = new AtomicInteger();
    CountDownLatch start = new CountDownLatch(1);
    ExecutorService pool = Executors.newFixedThreadPool(threads);
    try {
      List<Future<?>> futures = new ArrayList<>();
      for (int t = 0; t < threads; t++) {
        int thread = t;
        futures.add(
            pool.submit(
                () -> {
                  start.await();
                  for (int i = 0; i < callsPerThread; i++) {
                    if (limiter.tryAcquire(shared)) {
                      granted.incrementAndGet();
                    }
                    // and a stream of other sources that keeps the eviction busy
                    limiter.tryAcquire(
                        InetAddress.getByAddress(
                            new byte[] {10, (byte) thread, (byte) (i >> 8), (byte) i}));
                  }
                  return null;
                }));
      }
      start.countDown();
      for (Future<?> future : futures) {
        future.get(60, TimeUnit.SECONDS);
      }
    } finally {
      pool.shutdownNow();
    }

    // the clock stands still, so the shared source gets exactly its burst — unless eviction
    // dropped its bucket, which it must not while it is the most depleted one
    assertThat(granted.get()).isEqualTo(capacity);
    assertThat(limiter.trackedSources()).isLessThanOrEqualTo(64);
    assertThat(limiter.rejectedTotal()).isGreaterThanOrEqualTo(threads * callsPerThread - capacity);
  }

  private SourceRateLimiter limiter(
      double capacity,
      double refillPerSecond,
      double aggregateCapacity,
      double aggregateRefillPerSecond,
      int maxTracked) {
    return new SourceRateLimiter(
        capacity,
        refillPerSecond,
        aggregateCapacity,
        aggregateRefillPerSecond,
        maxTracked,
        clock::get);
  }

  @Test
  void rotatingThroughTheSlash64sOfOneSlash48IsLimitedByTheAggregate() throws Exception {
    SourceRateLimiter limiter = limiter(4, 1, 10, 2, 4096);

    int granted = 0;
    for (int i = 0; i < 5000; i++) {
      if (limiter.tryAcquire(ip("2001:db8:1:" + Integer.toHexString(i) + "::1"))) {
        granted++;
      }
    }
    assertThat(granted).isEqualTo(10);

    // the aggregate refills at its own rate, whatever /64 asks
    clock.addAndGet(SECOND);
    granted = 0;
    for (int i = 0; i < 100; i++) {
      if (limiter.tryAcquire(ip("2001:db8:1:" + Integer.toHexString(7000 + i) + "::1"))) {
        granted++;
      }
    }
    assertThat(granted).isEqualTo(2);

    // another /48 has an aggregate of its own
    assertThat(limiter.tryAcquire(ip("2001:db8:2::1"))).isTrue();
  }

  @Test
  void rotationKeepsWorkingWhenTheTableOfSlash64sOverflows() throws Exception {
    SourceRateLimiter limiter = limiter(4, 1, 10, 0.001, 64);

    int granted = 0;
    for (int i = 0; i < 20_000; i++) {
      if (limiter.tryAcquire(ip("2001:db8:1:" + Integer.toHexString(i % 0x10000) + "::1"))) {
        granted++;
      }
    }

    assertThat(granted).isEqualTo(10);
    assertThat(limiter.trackedSources()).isLessThanOrEqualTo(64);
  }

  @Test
  void aSlash64OverItsLimitDoesNotChargeTheAggregate() throws Exception {
    SourceRateLimiter limiter = limiter(2, 1, 4, 1, 16);
    InetAddress busy = ip("2001:db8:1:1::1");

    assertThat(acquireUntilRejected(limiter, busy)).isEqualTo(2);
    assertThat(limiter.tryAcquire(busy)).isFalse();

    // the two refused calls cost the /48 nothing: two tokens are left for its other /64s
    assertThat(limiter.tryAcquire(ip("2001:db8:1:2::1"))).isTrue();
    assertThat(limiter.tryAcquire(ip("2001:db8:1:3::1"))).isTrue();
    assertThat(limiter.tryAcquire(ip("2001:db8:1:4::1"))).isFalse();
  }

  @Test
  void aSlash64RefusedByTheAggregateKeepsItsOwnTokens() throws Exception {
    // the /64 refills slowly, the /48 fast
    SourceRateLimiter limiter = limiter(3, 0.001, 3, 10, 16);
    InetAddress quiet = ip("2001:db8:1:1::1");
    assertThat(limiter.tryAcquire(quiet)).isTrue();
    assertThat(limiter.tryAcquire(ip("2001:db8:1:2::1"))).isTrue();
    assertThat(limiter.tryAcquire(ip("2001:db8:1:3::1"))).isTrue();
    // the /48 is empty; these refusals must not cost the quiet /64 its two remaining tokens
    assertThat(limiter.tryAcquire(quiet)).isFalse();
    assertThat(limiter.tryAcquire(quiet)).isFalse();

    clock.addAndGet(SECOND); // the /48 is full again

    assertThat(limiter.tryAcquire(quiet)).isTrue();
    assertThat(limiter.tryAcquire(quiet)).isTrue();
    assertThat(limiter.tryAcquire(quiet)).isFalse();
  }

  @Test
  void acquireTellsWhichLevelRefused() throws Exception {
    SourceRateLimiter limiter = limiter(2, 0.001, 3, 0.001, 16);
    InetAddress first = ip("2001:db8:1:1::1");

    assertThat(limiter.acquire(first)).isEqualTo(SourceRateLimiter.Decision.GRANTED);
    assertThat(limiter.acquire(first)).isEqualTo(SourceRateLimiter.Decision.GRANTED);
    assertThat(limiter.acquire(first)).isEqualTo(SourceRateLimiter.Decision.REFUSED_SOURCE);
    InetAddress second = ip("2001:db8:1:2::1");
    assertThat(limiter.acquire(second)).isEqualTo(SourceRateLimiter.Decision.GRANTED);
    // the /48 is empty now, while the second /64 still has a token of its own
    assertThat(limiter.acquire(second)).isEqualTo(SourceRateLimiter.Decision.REFUSED_AGGREGATE);
    assertThat(limiter.acquire(ip("192.0.2.1"))).isEqualTo(SourceRateLimiter.Decision.GRANTED);
    assertThat(limiter.rejectedTotal()).isEqualTo(2);
  }

  @Test
  void aggregateKeysNameTheSlash48() throws Exception {
    assertThat(SourceRateLimiter.aggregateOf(ip("2001:db8:1:ffff::1")))
        .isEqualTo("2001:db8:1::/48");
    assertThat(SourceRateLimiter.aggregateOf(ip("192.0.2.45"))).isEqualTo("192.0.2.45");
  }

  @Test
  void ipv4SourcesAreNotLimitedByAnAggregate() throws Exception {
    SourceRateLimiter limiter = limiter(3, 1, 1, 0.001, 16);

    // 192.0.2.0/24 and 192.0.0.0/16 are no aggregate: each address has its full burst
    for (int i = 1; i <= 50; i++) {
      assertThat(acquireUntilRejected(limiter, ip("192.0.2." + i)))
          .as("192.0.2.%d", i)
          .isEqualTo(3);
    }
  }

  @Test
  void theFourArgumentConstructorGivesTheAggregateFourTimesTheBurstAndRate() throws Exception {
    SourceRateLimiter limiter = limiter(5, 1, 4096);

    int granted = 0;
    for (int i = 0; i < 1000; i++) {
      if (limiter.tryAcquire(ip("2001:db8:1:" + Integer.toHexString(i) + "::1"))) {
        granted++;
      }
    }
    assertThat(granted).isEqualTo(20);

    clock.addAndGet(SECOND);
    granted = 0;
    for (int i = 1000; i < 1100; i++) {
      if (limiter.tryAcquire(ip("2001:db8:1:" + Integer.toHexString(i) + "::1"))) {
        granted++;
      }
    }
    assertThat(granted).isEqualTo(4);
  }

  @Test
  void a6to4AddressIsTheIpv4AddressItCarries() throws Exception {
    assertThat(SourceRateLimiter.sourceOf(ip("2002:c000:0207:1234::1")))
        .isEqualTo(SourceRateLimiter.sourceOf(ip("192.0.2.7")));
    assertThat(SourceRateLimiter.sourceOf(ip("2002:c000:0207:ffff:1:2:3:4")))
        .hasToString("192.0.2.7");

    SourceRateLimiter limiter = limiter(3, 1, 16);
    assertThat(limiter.tryAcquire(ip("192.0.2.7"))).isTrue();
    assertThat(limiter.tryAcquire(ip("2002:c000:207:1::1"))).isTrue();
    assertThat(limiter.tryAcquire(ip("2002:c000:207:2::1"))).isTrue();
    assertThat(limiter.tryAcquire(ip("2002:c000:207:3::1"))).isFalse();
    assertThat(limiter.tryAcquire(ip("192.0.2.7"))).isFalse();
    assertThat(limiter.trackedSources()).isEqualTo(1);
  }

  @Test
  void aTeredoAddressIsTheClientIpv4AddressItCarries() throws Exception {
    // server 192.0.2.1, flags 0x8000, port 0xfffe^0xffff, client 198.51.100.9 ^ 0xffffffff
    assertThat(SourceRateLimiter.sourceOf(ip("2001:0:c000:201:8000:fffe:39cc:9bf6")))
        .isEqualTo(SourceRateLimiter.sourceOf(ip("198.51.100.9")));
    // another server, other flags and port: still the same client
    assertThat(SourceRateLimiter.sourceOf(ip("2001:0:cb00:7101:0:1234:39cc:9bf6")))
        .hasToString("198.51.100.9");
    // two clients behind one server are two sources
    assertThat(SourceRateLimiter.sourceOf(ip("2001:0:c000:201:8000:fffe:39cc:9bf5")))
        .hasToString("198.51.100.10");
    // 2001:db8::/32 is no Teredo prefix
    assertThat(SourceRateLimiter.sourceOf(ip("2001:db8:0:0:0:0:39cc:9bf6")))
        .hasToString("2001:db8:0:0::/64");
  }

  @Test
  void theAggregatesStayBoundedToo() throws Exception {
    SourceRateLimiter limiter = limiter(3, 1, 8);

    for (int i = 0; i < 1000; i++) {
      limiter.tryAcquire(ip("2001:db8:" + Integer.toHexString(i) + "::1"));
      assertThat(limiter.trackedSources()).isLessThanOrEqualTo(8);
      assertThat(limiter.trackedAggregates()).isLessThanOrEqualTo(8);
    }
  }

  @Test
  void aFullTableWithoutFullBucketsDropsTheFullestSixteenthAtOnce() throws Exception {
    SourceRateLimiter limiter = limiter(100, 0.001, 32);
    // 32 sources, source i spends i + 1 tokens: 192.0.2.0 is the fullest
    for (int i = 0; i < 32; i++) {
      InetAddress source = ip("192.0.2." + i);
      for (int k = 0; k <= i; k++) {
        limiter.tryAcquire(source);
      }
    }
    assertThat(limiter.trackedSources()).isEqualTo(32);

    limiter.tryAcquire(ip("198.51.100.1"));

    // two of 32 dropped at once, the two fullest; the next new source finds room without a scan
    assertThat(limiter.trackedSources()).isEqualTo(31);
    limiter.tryAcquire(ip("198.51.100.2"));
    assertThat(limiter.trackedSources()).isEqualTo(32);
    // the third fullest still has its 97 tokens, the fullest two come back with a full bucket
    assertThat(acquireUntilRejected(limiter, ip("192.0.2.2"))).isEqualTo(97);
    assertThat(acquireUntilRejected(limiter, ip("192.0.2.0"))).isEqualTo(100);
    assertThat(acquireUntilRejected(limiter, ip("192.0.2.1"))).isEqualTo(100);
  }

  @Test
  void invalidParametersAreRejected() {
    assertThatThrownBy(() -> limiter(0.5, 1, 1)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> limiter(1, 0, 1)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> limiter(1, Double.NaN, 1))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> limiter(1, 1, 0)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new SourceRateLimiter(1, 1, 1, null))
        .isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> limiter(1, 1, 0.5, 1, 1)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> limiter(1, 1, 1, 0, 1)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> limiter(1, 1, 1, Double.POSITIVE_INFINITY, 1))
        .isInstanceOf(IllegalArgumentException.class);
  }
}
