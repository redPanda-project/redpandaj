package im.redpanda.ops;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.File;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ProcessRestartTest {

  @TempDir File dir;

  @Test
  void savingThatHangsEndsInAHalt() throws Exception {
    CountDownLatch halted = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    ProcessRestart restart =
        new ProcessRestart(
            new File(dir, ".restart"),
            context -> {
              try {
                release.await();
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
              }
            },
            () -> {},
            halted::countDown,
            10);
    Thread caller = new Thread(() -> restart.restart(null));
    caller.start();
    try {
      assertThat(halted.await(10, TimeUnit.SECONDS)).isTrue();
    } finally {
      release.countDown();
      caller.join(10_000);
    }
  }

  @Test
  void savingThatFailsStillExits() {
    AtomicInteger exits = new AtomicInteger();
    File marker = new File(dir, ".restart");
    ProcessRestart restart =
        new ProcessRestart(
            marker,
            context -> {
              throw new AssertionError("cannot save");
            },
            exits::incrementAndGet,
            () -> {},
            60_000);

    assertThatThrownBy(() -> restart.restart(null)).isInstanceOf(AssertionError.class);

    assertThat(exits).hasValue(1);
    assertThat(marker).exists();
  }

  @Test
  void markerThatCannotBeCreatedStillExits() {
    AtomicInteger exits = new AtomicInteger();
    ProcessRestart restart =
        new ProcessRestart(
            new File(dir, "missing/.restart"),
            context -> {},
            exits::incrementAndGet,
            () -> {},
            60_000);

    restart.restart(null);

    assertThat(exits).hasValue(1);
  }

  @Test
  void errorWhileWritingTheMarkerIsTriedOnceMore() {
    AtomicInteger exits = new AtomicInteger();
    AtomicInteger tries = new AtomicInteger();
    File marker =
        new File(dir, ".restart") {
          @Override
          public boolean exists() {
            if (tries.incrementAndGet() == 1) {
              throw new AssertionError("first try");
            }
            return super.exists();
          }
        };
    ProcessRestart restart =
        new ProcessRestart(marker, context -> {}, exits::incrementAndGet, () -> {}, 60_000);

    assertThatThrownBy(() -> restart.restart(null)).isInstanceOf(AssertionError.class);

    assertThat(new File(dir, ".restart")).exists();
    assertThat(exits).hasValue(1);
  }

  @Test
  void withoutAGuardThreadTheMarkerIsWrittenAndTheProcessHalts() {
    AtomicInteger exits = new AtomicInteger();
    AtomicInteger halts = new AtomicInteger();
    File marker = new File(dir, ".restart");
    ProcessRestart restart =
        new ProcessRestart(
            marker, context -> {}, exits::incrementAndGet, halts::incrementAndGet, 60_000) {
          @Override
          void startHaltGuard() {
            throw new OutOfMemoryError("no thread");
          }
        };

    assertThatThrownBy(() -> restart.restart(null)).isInstanceOf(OutOfMemoryError.class);

    assertThat(marker).exists();
    assertThat(halts).hasValue(1);
    assertThat(exits).hasValue(0);
  }
}
