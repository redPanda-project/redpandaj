package im.redpanda.crypto.suite;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class BundleFetchLimitsTest {

  @Test
  void theLimitIsPositive() {
    assertThat(BundleFetchLimits.STANDARD.bundlesPerConnectionAndDay()).isEqualTo(256);
    assertThatThrownBy(() -> new BundleFetchLimits(0)).isInstanceOf(IllegalArgumentException.class);
  }
}
