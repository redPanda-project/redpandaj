package im.redpanda;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** What a process with several nodes says when it starts. */
class SeveralNodesReportTest {

  private final List<Level> levels = new ArrayList<>();
  private final AbstractAppender appender =
      new AbstractAppender("report", null, null, true, Property.EMPTY_ARRAY) {
        @Override
        public void append(LogEvent event) {
          levels.add(event.getLevel());
        }
      };
  private final Logger logger = (Logger) LogManager.getLogger(App.class);

  @BeforeEach
  void listen() {
    logger.setLevel(Level.INFO);
    appender.start();
    logger.addAppender(appender);
  }

  @AfterEach
  void stopListening() {
    logger.removeAppender(appender);
    // adding an appender gave the logger an entry of its own, which would hide that of a later test
    logger.getContext().getConfiguration().removeLogger(logger.getName());
    logger.getContext().updateLoggers();
  }

  @Test
  void itWarnsOnceWhateverIsConfigured() {
    App.reportSeveralNodes(3);

    assertThat(levels).containsExactly(Level.WARN);
  }
}
