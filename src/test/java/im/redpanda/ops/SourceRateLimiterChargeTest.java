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
  void takesOneTokenOfTheSourceAndNeverGoesBelowZero() {
    SourceRateLimiter limiter = new SourceRateLimiter(3, 1, 16, clock::get);
    InetAddress source = address("192.0.2.1");

    limiter.charge(source);
    assertThat(limiter.tryAcquire(source)).isTrue();
    assertThat(limiter.tryAcquire(source)).isTrue();
    assertThat(limiter.tryAcquire(source)).isFalse();
    limiter.charge(source);
    limiter.charge(source);

    // one second brings one token back: no debt was built up
    clock.addAndGet(1_000_000_000L);
    assertThat(limiter.tryAcquire(source)).isTrue();
    assertThat(limiter.rejectedTotal()).isEqualTo(1);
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
