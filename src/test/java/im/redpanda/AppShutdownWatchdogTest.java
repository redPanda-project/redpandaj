package im.redpanda;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/** T237: the watchdog which ends a process whose shutdown does not return. */
class AppShutdownWatchdogTest {

  @Test
  void itHaltsAfterTheGivenTimeFromADaemonThread() throws Exception {
    CountDownLatch halted = new CountDownLatch(1);
    long start = System.nanoTime();

    Thread watchdog = App.armShutdownWatchdog(300, halted::countDown);

    assertThat(watchdog.isDaemon()).isTrue();
    assertThat(halted.await(20, TimeUnit.SECONDS)).isTrue();
    assertThat(System.nanoTime() - start)
        .isGreaterThanOrEqualTo(TimeUnit.MILLISECONDS.toNanos(300));
  }
}
