package im.redpanda.crypto.suite;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

class HandshakeLimitsTest {

  @Test
  void everyValueMustBePositive() {
    for (int zero = 0; zero < HandshakeLimits.class.getRecordComponents().length; zero++) {
      int at = zero;
      int[] v = IntStream.range(0, 7).map(i -> i == at ? 0 : 1).toArray();
      assertThatThrownBy(() -> new HandshakeLimits(v[0], v[1], v[2], v[3], v[4], v[5], v[6]))
          .isInstanceOf(IllegalArgumentException.class);
    }
  }
}
