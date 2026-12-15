package im.redpanda;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.crypto.suite.MissingLibraryProviderFixture;
import im.redpanda.testutil.IsolatedNodeClasses;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The start-up check of the crypto registry in {@link App#main}: a registry that cannot be built
 * stops the start with one fatal line naming the cause, before any node state is touched.
 */
class AppCryptoStartCheckTest {

  private static final String LOGGER = App.class.getName();
  private static final String FATAL_PREFIX =
      "the crypto registry could not be built - redpanda cannot start";

  @TempDir Path temp;

  private final List<LogEvent> events = new CopyOnWriteArrayList<>();
  private volatile long testThreadId;
  private LoggerContext context;
  private CapturingAppender appender;

  private final class CapturingAppender extends AbstractAppender {
    private CapturingAppender() {
      super("AppCryptoStartCheckTestAppender", null, null, true, Property.EMPTY_ARRAY);
    }

    @Override
    public void append(LogEvent event) {
      if (event.getThreadId() == testThreadId) {
        events.add(event.toImmutable());
      }
    }
  }

  @BeforeEach
  void setUp() {
    testThreadId = Thread.currentThread().threadId();
    context = (LoggerContext) LogManager.getContext(false);
    appender = new CapturingAppender();
    appender.start();
    LoggerConfig loggerConfig = new LoggerConfig(LOGGER, Level.ALL, false);
    loggerConfig.addAppender(appender, Level.ALL, null);
    context.getConfiguration().addLogger(LOGGER, loggerConfig);
    context.updateLoggers();
  }

  @AfterEach
  void tearDown() {
    context.getConfiguration().removeLogger(LOGGER);
    context.updateLoggers();
    appender.stop();
  }

  @Test
  void aWorkingRegistryPassesSilently() {
    assertThat(App.cryptoRegistryUsable(() -> {})).isTrue();
    assertThat(events).isEmpty();
  }

  @Test
  void aFailingRegistryIsOneFatalLineWithTheWholeCauseChain() {
    IllegalStateException failure =
        new IllegalStateException(
            "crypto registry could not be built: no provider",
            new NoClassDefFoundError("org/example/Missing"));

    assertThat(
            App.cryptoRegistryUsable(
                () -> {
                  throw failure;
                }))
        .isFalse();

    assertThat(events).hasSize(1);
    LogEvent event = events.get(0);
    assertThat(event.getLevel()).isEqualTo(Level.FATAL);
    assertThat(event.getMessage().getFormattedMessage())
        .startsWith(FATAL_PREFIX)
        .contains(
            "java.lang.IllegalStateException: crypto registry could not be built: no provider"
                + " <- caused by java.lang.NoClassDefFoundError: org/example/Missing");
    assertThat(event.getThrown()).isSameAs(failure);
  }

  @Test
  void aLinkageErrorIsCaughtToo() {
    assertThat(
            App.cryptoRegistryUsable(
                () -> {
                  throw new NoClassDefFoundError("org/example/Missing");
                }))
        .isFalse();
    assertThat(events).hasSize(1);
    assertThat(events.get(0).getLevel()).isEqualTo(Level.FATAL);
  }

  /** The real check against a registry whose provider fails: the copy of App in its own loader. */
  @Test
  void theRealCheckFailsOnABrokenRegistry() throws Throwable {
    try (IsolatedNodeClasses isolated =
        IsolatedNodeClasses.withProvider(App.class, MissingLibraryProviderFixture.class, temp)) {
      Runnable touch =
          () -> {
            try {
              isolated.invokeStatic(App.class, "touchCryptoRegistry", new Class<?>[0]);
            } catch (RuntimeException | Error e) {
              throw e;
            } catch (Throwable e) {
              throw new AssertionError(e);
            }
          };

      Object usable =
          isolated.invokeStatic(
              App.class, "cryptoRegistryUsable", new Class<?>[] {Runnable.class}, touch);

      assertThat(usable).isEqualTo(false);
      assertThat(events).hasSize(1);
      LogEvent event = events.get(0);
      assertThat(event.getLevel()).isEqualTo(Level.FATAL);
      assertThat(event.getMessage().getFormattedMessage())
          .startsWith(FATAL_PREFIX)
          .contains("crypto registry could not be built")
          .contains("java.lang.NoClassDefFoundError: org/example/MissingCryptoLibrary");
    }
  }

  @Test
  void theCauseChainStopsAtACycle() {
    RuntimeException outer = new RuntimeException("outer");
    RuntimeException inner = new RuntimeException("inner", outer);
    outer.initCause(inner);
    assertThat(App.causeChain(outer))
        .isEqualTo(
            "java.lang.RuntimeException: outer <- caused by java.lang.RuntimeException: inner");
  }
}
