package im.redpanda.updater;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import org.junit.jupiter.api.Test;

class TransferPaceTest {

  private static long seconds(long seconds) {
    return Duration.ofSeconds(seconds).toNanos();
  }

  @Test
  void thirtySecondsWithoutProgressEndATransferThatMayStall() {
    TransferPace pace = new TransferPace(0);
    pace.progress(seconds(10), 1);

    assertThat(pace.expired(seconds(40) - 1, false, true)).isEmpty();
    assertThat(pace.expired(seconds(40), false, false)).isEmpty();
    assertThat(pace.expired(seconds(40), false, true)).isPresent();
  }

  @Test
  void anHourEndsEveryTransfer() {
    TransferPace pace = new TransferPace(0);
    pace.progress(seconds(3599), 1);

    assertThat(pace.expired(seconds(3600) - 1, false, true)).isEmpty();
    assertThat(pace.expired(seconds(3600), false, false)).contains("not done within an hour");
  }

  @Test
  void theMinimumRateCountsOverAMinuteInWhichOthersWait() {
    TransferPace pace = new TransferPace(0);
    assertThat(pace.expired(seconds(100), false, false)).isEmpty();
    pace.progress(seconds(130), TransferPace.WINDOW_BYTES);

    assertThat(pace.expired(seconds(160), true, false)).isEmpty();
    pace.progress(seconds(161), 2 * TransferPace.WINDOW_BYTES - 1);
    assertThat(pace.expired(seconds(220), true, false)).contains("below the minimum rate");
  }

  @Test
  void theMinimumRateIsSixteenKibibytesASecond() {
    TransferPace pace = new TransferPace(0);
    assertThat(pace.expired(0, true, false)).isEmpty();
    pace.progress(seconds(59), 960 * 1024);

    assertThat(pace.expired(seconds(60), true, false)).isEmpty();
  }
}
