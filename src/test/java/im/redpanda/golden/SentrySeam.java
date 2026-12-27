package im.redpanda.golden;

import im.redpanda.ops.Log;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Configuration;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.apache.logging.log4j.core.config.Property;

/**
 * Sees what reaches {@code Log.sentry(Throwable)} on the calling thread: with {@code
 * Log.sentryAllowed == false} (as in every test, and forced here while the seam is open) it writes
 * the throwable through {@code Log}'s own log4j logger at WARN, and nothing else does: every quiet
 * drop path writes at INFO or below, or through another logger. So "nothing at WARN or above from
 * {@code Log}" is "nothing reached {@code Log.sentry(Throwable)}".
 *
 * <p>Limit: {@code Log.sentry(String)} with Sentry switched off returns without a trace and is not
 * observable without touching production fields; no reject path of garlic or flaschenpost calls it
 * at {@code main} {@code 0bcb045}.
 *
 * <p>Only events of the thread that opened the seam are kept (threads left over by other test
 * classes of a reused fork log through {@code Log} too).
 */
final class SentrySeam implements AutoCloseable {

  private static final String LOG_LOGGER = Log.class.getName();

  private final List<LogEvent> events = new CopyOnWriteArrayList<>();
  private final long threadId = Thread.currentThread().threadId();
  private final LoggerContext context = (LoggerContext) LogManager.getContext(false);
  private final Appender appender = new Appender();
  private final boolean sentryAllowedBefore = Log.sentryAllowed;

  private final class Appender extends AbstractAppender {
    private Appender() {
      super("GoldenSentrySeam", null, null, true, Property.EMPTY_ARRAY);
    }

    @Override
    public void append(LogEvent event) {
      if (event.getThreadId() == threadId) {
        events.add(event.toImmutable());
      }
    }
  }

  private SentrySeam() {
    Log.sentryAllowed = false;
    appender.start();
    Configuration configuration = context.getConfiguration();
    LoggerConfig loggerConfig = new LoggerConfig(LOG_LOGGER, Level.ALL, false);
    loggerConfig.addAppender(appender, Level.ALL, null);
    configuration.addLogger(LOG_LOGGER, loggerConfig);
    context.updateLoggers();
  }

  static SentrySeam open() {
    return new SentrySeam();
  }

  /** What reached {@code Log.sentry(Throwable)} since the seam was opened, as "LEVEL message". */
  List<String> loud() {
    return events.stream()
        .filter(event -> event.getLevel().isMoreSpecificThan(Level.WARN))
        .map(event -> event.getLevel() + " " + event.getMessage().getFormattedMessage())
        .toList();
  }

  @Override
  public void close() {
    context.getConfiguration().removeLogger(LOG_LOGGER);
    context.updateLoggers();
    appender.stop();
    Log.sentryAllowed = sentryAllowedBefore;
  }
}
