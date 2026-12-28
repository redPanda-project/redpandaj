package im.redpanda.core;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import im.redpanda.mailbox.HeldUpStore;
import im.redpanda.routing.graph.NodeStore;
import im.redpanda.transport.Saver;
import java.nio.file.Path;
import java.security.Security;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** T237: the time budget of {@link Server#shutdown} and the isolation of its steps. */
class ServerShutdownBoundsTest {

  static {
    Security.addProvider(new org.bouncycastle.jce.provider.BouncyCastleProvider());
  }

  private static final int PORT = 59727;

  @TempDir static Path peersDir;
  private static String previousPeersDir;

  private final CountDownLatch release = new CountDownLatch(1);
  private final AtomicInteger saves = new AtomicInteger();
  private volatile boolean hang;
  private volatile boolean fail;

  private final List<String> warnings = new CopyOnWriteArrayList<>();
  private AbstractAppender appender;
  private ServerContext serverContext;

  @BeforeAll
  static void usePrivatePeersDir() {
    previousPeersDir = System.setProperty(Saver.PEERS_DIR_PROPERTY, peersDir.toString());
  }

  @AfterAll
  static void restorePreviousPeersDir() {
    if (previousPeersDir == null) {
      System.clearProperty(Saver.PEERS_DIR_PROPERTY);
    } else {
      System.setProperty(Saver.PEERS_DIR_PROPERTY, previousPeersDir);
    }
  }

  @BeforeEach
  void setUp() {
    Server.setShuttingDown(false);
    appender =
        new AbstractAppender("ServerShutdownBoundsTest", null, null, true, Property.EMPTY_ARRAY) {
          @Override
          public void append(LogEvent event) {
            if (event.getLevel().isMoreSpecificThan(Level.WARN)) {
              warnings.add(event.getMessage().getFormattedMessage());
            }
          }
        };
    appender.start();
    ((Logger) LogManager.getLogger(Server.class)).addAppender(appender);

    serverContext = new ServerContext();
    serverContext.setPort(PORT);
    LocalSettings settings =
        new LocalSettings() {
          @Override
          public synchronized void save(int port) {
            saves.incrementAndGet();
            if (hang) {
              awaitRelease();
            }
            if (fail) {
              fail = false;
              throw new IllegalStateException("save failed on purpose");
            }
          }
        };
    serverContext.setLocalSettings(settings);
    serverContext.setNodeId(settings.getMyIdentity());
    serverContext.setNodeStore(NodeStore.buildWithMemoryCacheOnly(serverContext));
  }

  @AfterEach
  void tearDown() throws Exception {
    release.countDown();
    // a released step goes on writing: wait for it before its directories go away
    for (Thread thread : Thread.getAllStackTraces().keySet()) {
      if (thread.getName().equals("shutdown-persist")) {
        thread.join(30_000);
      }
    }
    java.nio.file.Files.deleteIfExists(Path.of("data/nodeGraph" + PORT + ".json"));
    Server.persistThreadStarter = Thread::start;
    Server.shutdownBudgetMillis = 8_000;
    Server.setOnShutdownBegin(null);
    Server.setShuttingDown(false);
    ((Logger) LogManager.getLogger(Server.class)).removeAppender(appender);
  }

  private void awaitRelease() {
    try {
      release.await(60, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  @Test
  void theMailboxStoreLeavesHalfOfTheBudgetToTheOtherSteps(@TempDir Path directory) {
    Server.shutdownBudgetMillis = 4_000;
    serverContext.setOutboundStore(
        HeldUpStore.withPendingChange(directory.resolve("o.mapdb"), release));
    long start = System.nanoTime();

    Server.shutdown(serverContext);

    assertThat(System.nanoTime() - start).isBetween(millis(2_000), millis(3_900));
    assertThat(warnings).isEmpty();
  }

  @Test
  void aHangingStepEndsAtTheBudgetWithOneWarningForAllCallers() {
    Server.shutdownBudgetMillis = 1_000;
    hang = true;
    long start = System.nanoTime();

    Server.shutdown(serverContext);
    long first = System.nanoTime() - start;
    Server.shutdown(serverContext);
    long both = System.nanoTime() - start;

    assertThat(first).isBetween(millis(900), millis(10_000));
    // the second call gets no new budget
    assertThat(both - first).isLessThan(millis(700));
    assertThat(warnings)
        .containsExactly(
            "shutdown not finished within 1000 ms, giving up on step 'local settings'");
    assertThat(saves).hasValue(1);
  }

  @Test
  void parallelCallersShareTheBudget() throws Exception {
    Server.shutdownBudgetMillis = 1_500;
    hang = true;
    Thread first = new Thread(() -> Server.shutdown(serverContext));
    Thread second = new Thread(() -> Server.shutdown(serverContext));

    first.start();
    second.start();
    first.join(20_000);
    second.join(20_000);

    assertThat(first.isAlive()).isFalse();
    assertThat(second.isAlive()).isFalse();
    assertThat(saves).hasValue(1);
    assertThat(warnings).hasSize(1);
  }

  @Test
  void aThrowingStepDoesNotSkipTheOthers() {
    fail = true;
    NodeStore store = serverContext.getNodeStore();
    Path peersFile = peersDir.resolve("peers.json");
    peersFile.toFile().delete();

    assertThatThrownBy(() -> Server.shutdown(serverContext))
        .isInstanceOf(IllegalStateException.class);

    assertThat(peersFile).exists();
    assertThat(isClosed(store)).isTrue();
  }

  @Test
  void anInterruptedCallerStillFinishesTheSaveAndKeepsTheFlag() {
    AtomicBoolean flagKept = new AtomicBoolean();
    Thread.currentThread().interrupt();
    try {
      Server.shutdown(serverContext);
    } finally {
      flagKept.set(Thread.interrupted());
    }

    assertThat(flagKept).isTrue();
    assertThat(saves).hasValue(1);
    assertThat(isClosed(serverContext.getNodeStore())).isTrue();
  }

  /** The flush of the node cache is the step which can take long on a slow disk. */
  @Test
  void aHangingFlushOfTheNodeCacheEndsAtTheBudget() throws Exception {
    ServerContext disk = new ServerContext();
    disk.setPort(59723);
    disk.setLocalSettings(serverContext.getLocalSettings());
    disk.setNodeStore(NodeStore.buildWithDiskCache(disk));
    java.lang.reflect.Field seam = NodeStore.class.getDeclaredField("betweenFlushStepsForTest");
    seam.setAccessible(true);
    CountDownLatch entered = new CountDownLatch(1);
    seam.set(
        null,
        (Runnable)
            () -> {
              entered.countDown();
              awaitRelease();
            });
    try {
      Server.shutdownBudgetMillis = 2_000;
      long start = System.nanoTime();

      Server.shutdown(disk);

      assertThat(System.nanoTime() - start).isLessThan(millis(15_000));
      assertThat(entered.getCount()).isZero();
      assertThat(warnings)
          .containsExactly("shutdown not finished within 2000 ms, giving up on step 'node cache'");
    } finally {
      release.countDown();
      disk.getNodeStore().close(); // waits for the released flush
      seam.set(null, null);
      java.nio.file.Files.deleteIfExists(Path.of("data/nodecache59723.mapdb"));
      java.nio.file.Files.deleteIfExists(Path.of("data/nodeGraph59723.json"));
    }
  }

  @Test
  void withoutAThreadOfItsOwnTheCallerSaves() {
    Server.persistThreadStarter =
        thread -> {
          throw new OutOfMemoryError("unable to create native thread");
        };

    Server.shutdown(serverContext);

    assertThat(saves).hasValue(1);
    assertThat(isClosed(serverContext.getNodeStore())).isTrue();
  }

  @Test
  void theListenerRunsOncePerLifecycle() {
    AtomicInteger begun = new AtomicInteger();
    Server.setOnShutdownBegin(begun::incrementAndGet);

    Server.beginShutdownClock();
    Server.shutdown(serverContext);
    Server.shutdown(serverContext);

    assertThat(begun).hasValue(1);
  }

  private static long millis(long millis) {
    return TimeUnit.MILLISECONDS.toNanos(millis);
  }

  private static boolean isClosed(NodeStore store) {
    try {
      java.lang.reflect.Method method = NodeStore.class.getDeclaredMethod("isClosed");
      method.setAccessible(true);
      return (boolean) method.invoke(store);
    } catch (ReflectiveOperationException e) {
      throw new AssertionError(e);
    }
  }
}
