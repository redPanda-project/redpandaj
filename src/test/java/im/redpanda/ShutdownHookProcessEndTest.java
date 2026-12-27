package im.redpanda;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.LocalSettings;
import im.redpanda.core.Server;
import im.redpanda.core.ServerContext;
import im.redpanda.routing.graph.NodeStore;
import java.io.BufferedReader;
import java.lang.reflect.Field;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * T237: the shutdown hook of {@link App} in a process of its own, ended by SIGTERM while something
 * hangs.
 */
class ShutdownHookProcessEndTest {

  private static final String READY = "child is ready";

  @TempDir Path workDir;

  @Test
  void aHangingStepEndsAtTheBudget() throws Exception {
    // the watchdog is far away: the budget of Server.shutdown has to end this
    Ended ended = terminate("step", 1_000, 60_000);

    // the JVM's own code for SIGTERM: the hook returned
    assertThat(ended.exitCode).as("%s", ended.output).isEqualTo(128 + 15);
    assertThat(ended.duration).as("%s", ended.output).isLessThan(Duration.ofSeconds(20));
    assertThat(ended.output)
        .anyMatch(
            line ->
                line.contains(
                    "shutdown not finished within 1000 ms, giving up on step 'local settings'"));
  }

  @Test
  void aHangingLogCallIsEndedByTheWatchdog() throws Exception {
    Ended ended = terminate("log", 1_000, 3_000);

    // the code of the watchdog's halt
    assertThat(ended.exitCode).as("%s", ended.output).isZero();
    assertThat(ended.duration).as("%s", ended.output).isLessThan(Duration.ofSeconds(20));
    assertThat(ended.output).anyMatch(line -> line.contains("shutdown hangs, halting the process"));
  }

  /** How the child ended; the duration is counted from the signal. */
  private record Ended(List<String> output, int exitCode, Duration duration) {}

  /** Starts the child and sends SIGTERM. */
  private Ended terminate(String mode, long budgetMillis, long haltMillis) throws Exception {
    Process process =
        new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                // as in the main log4j2.xml: logging stays up until App stops it
                "-Dlog4j2.shutdownHookEnabled=false",
                "-cp",
                System.getProperty("java.class.path"),
                Child.class.getName(),
                mode,
                Long.toString(budgetMillis),
                Long.toString(haltMillis))
            .directory(workDir.toFile())
            .redirectErrorStream(true)
            .start();
    List<String> output = new CopyOnWriteArrayList<>();
    CountDownLatch ready = new CountDownLatch(1);
    CompletableFuture<Void> reader =
        CompletableFuture.runAsync(
            () -> {
              try (BufferedReader lines = process.inputReader()) {
                lines
                    .lines()
                    .forEach(
                        line -> {
                          output.add(line);
                          if (line.contains(READY)) {
                            ready.countDown();
                          }
                        });
              } catch (java.io.IOException e) {
                throw new java.io.UncheckedIOException(e);
              }
            });
    try {
      assertThat(ready.await(60, TimeUnit.SECONDS)).as("%s", output).isTrue();

      long signalled = System.nanoTime();
      // not Process.destroy(): that closes the output stream as well
      process.toHandle().destroy();

      assertThat(process.waitFor(30, TimeUnit.SECONDS)).as("%s", output).isTrue();
      Duration duration = Duration.ofNanos(System.nanoTime() - signalled);
      reader.get(30, TimeUnit.SECONDS);
      return new Ended(output, process.exitValue(), duration);
    } finally {
      process.destroyForcibly();
    }
  }

  /** The wiring of {@link App} around a node without a network, with one part which hangs. */
  public static final class Child {
    public static void main(String[] args) throws Exception {
      boolean hangingStep = args[0].equals("step");
      Field budget = Server.class.getDeclaredField("shutdownBudgetMillis");
      budget.setAccessible(true);
      budget.setLong(null, Long.parseLong(args[1]));
      App.shutdownHaltMillis = Long.parseLong(args[2]);

      ServerContext serverContext = new ServerContext();
      serverContext.setPort(59729);
      LocalSettings settings =
          new LocalSettings() {
            @Override
            public synchronized void save(int port) {
              if (hangingStep) {
                hang();
              }
            }
          };
      serverContext.setLocalSettings(settings);
      serverContext.setNodeStore(NodeStore.buildWithMemoryCacheOnly(serverContext));
      if (!hangingStep) {
        hangOnTheFirstLineOfTheHook();
      }
      App.registerShutdownHook(serverContext);

      System.out.println(READY);
      hang();
    }

    private static void hangOnTheFirstLineOfTheHook() {
      AbstractAppender appender =
          new AbstractAppender("hanging", null, null, true, Property.EMPTY_ARRAY) {
            @Override
            public void append(LogEvent event) {
              if (event.getMessage().getFormattedMessage().startsWith("started shutdownhook")) {
                hang();
              }
            }
          };
      appender.start();
      ((Logger) LogManager.getLogger(App.class)).addAppender(appender);
    }

    private static void hang() {
      try {
        new CountDownLatch(1).await();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
  }
}
