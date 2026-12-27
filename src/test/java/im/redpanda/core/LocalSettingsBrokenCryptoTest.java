package im.redpanda.core;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

import im.redpanda.crypto.suite.MissingLibraryProviderFixture;
import im.redpanda.testutil.IsolatedNodeClasses;
import java.io.File;
import java.nio.file.Files;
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
 * A crypto registry that cannot be built is no unreadable settings file: {@link
 * LocalSettings#load(int)} must fail instead of logging "generating a NEW node identity" and
 * writing a fresh identity over the one on disk. Runs a copy of the node's classes whose only
 * algorithm provider fails, see {@link IsolatedNodeClasses}.
 */
class LocalSettingsBrokenCryptoTest {

  private static final String LOGGER = LocalSettings.class.getName();
  private static final int PORT = 49127;

  @TempDir Path temp;

  private final List<LogEvent> events = new CopyOnWriteArrayList<>();
  private volatile long testThreadId;
  private LoggerContext context;
  private CapturingAppender appender;

  private final class CapturingAppender extends AbstractAppender {
    private CapturingAppender() {
      super("LocalSettingsBrokenCryptoTestAppender", null, null, true, Property.EMPTY_ARRAY);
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
    deleteSettingsFiles();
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
    deleteSettingsFiles();
  }

  private static void deleteSettingsFiles() {
    LocalSettings.settingsFile(PORT).delete();
    LocalSettings.tmpSettingsFile(PORT).delete();
  }

  @Test
  void aBrokenRegistryNeitherReplacesNorReportsTheIdentityFile() throws Throwable {
    new LocalSettings().save(PORT);
    File file = LocalSettings.settingsFile(PORT);
    byte[] before = Files.readAllBytes(file.toPath());
    long modifiedBefore = file.lastModified();
    events.clear();

    Throwable thrown;
    try (IsolatedNodeClasses isolated =
        IsolatedNodeClasses.withProvider(
            LocalSettings.class, MissingLibraryProviderFixture.class, temp)) {
      thrown =
          catchThrowable(
              () ->
                  isolated.invokeStatic(
                      LocalSettings.class, "load", new Class<?>[] {int.class}, PORT));
    }

    assertThat(thrown)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageStartingWith("crypto registry could not be built")
        .hasRootCauseInstanceOf(NoClassDefFoundError.class);
    assertThat(events)
        .extracting(event -> event.getMessage().getFormattedMessage())
        .noneMatch(message -> message.contains("NEW node identity"));
    assertThat(Files.readAllBytes(file.toPath())).isEqualTo(before);
    assertThat(file.lastModified()).isEqualTo(modifiedBefore);
    assertThat(LocalSettings.tmpSettingsFile(PORT)).doesNotExist();
  }

  /** The same without a settings file: nothing is created either. */
  @Test
  void aBrokenRegistryWritesNoFreshSettingsFile() throws Throwable {
    Throwable thrown;
    try (IsolatedNodeClasses isolated =
        IsolatedNodeClasses.withProvider(
            LocalSettings.class, MissingLibraryProviderFixture.class, temp)) {
      thrown =
          catchThrowable(
              () ->
                  isolated.invokeStatic(
                      LocalSettings.class, "load", new Class<?>[] {int.class}, PORT));
    }

    assertThat(thrown).isInstanceOf(IllegalStateException.class);
    assertThat(events).isEmpty();
    assertThat(LocalSettings.settingsFile(PORT)).doesNotExist();
    assertThat(LocalSettings.tmpSettingsFile(PORT)).doesNotExist();
  }
}
