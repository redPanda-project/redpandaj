package im.redpanda.ops;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

/** {@link SourceRateLimiter#charge}: a second payment for work already granted. */
class SourceRateLimiterChargeTest {

  private final AtomicLong clock = new AtomicLong();

  private static InetAddress address(String literal) {
    try {
      return InetAddress.getByName(literal);
    } catch (UnknownHostException e) {
      throw new IllegalStateException(e);
    }
  }

  @Test
  void costsASourceWithoutTokensItsNextOnes() {
    SourceRateLimiter limiter = new SourceRateLimiter(1, 1, 16, clock::get);
    InetAddress source = address("192.0.2.1");

    assertThat(limiter.tryAcquire(source)).isTrue();
    limiter.charge(source);

    // the first second pays the debt, the second one brings the next token
    clock.addAndGet(1_000_000_000L);
    assertThat(limiter.tryAcquire(source)).isFalse();
    clock.addAndGet(1_000_000_000L);
    assertThat(limiter.tryAcquire(source)).isTrue();
  }

  @Test
  void buildsUpADebtOfEightTokensAtMost() {
    SourceRateLimiter limiter = new SourceRateLimiter(1, 1, 16, clock::get);
    InetAddress source = address("192.0.2.1");

    for (int i = 0; i < 30; i++) {
      limiter.charge(source);
    }

    clock.addAndGet(8_000_000_000L);
    assertThat(limiter.tryAcquire(source)).isFalse();
    clock.addAndGet(1_000_000_000L);
    assertThat(limiter.tryAcquire(source)).isTrue();
  }

  @Test
  void takesOneTokenOfTheSlash48Too() {
    SourceRateLimiter limiter = new SourceRateLimiter(2, 1, 2, 1, 16, clock::get);

    limiter.charge(address("2001:db8:1:1::1"));
    limiter.charge(address("2001:db8:1:2::1"));

    assertThat(limiter.acquire(address("2001:db8:1:3::1")))
        .isEqualTo(SourceRateLimiter.Decision.REFUSED_AGGREGATE);
  }
}
