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

  @Test
  void invalidParametersAreRejected() {
    assertThatThrownBy(() -> limiter(0.5, 1, 1)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> limiter(1, 0, 1)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> limiter(1, Double.NaN, 1))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> limiter(1, 1, 0)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new SourceRateLimiter(1, 1, 1, null))
        .isInstanceOf(NullPointerException.class);
  }
}
