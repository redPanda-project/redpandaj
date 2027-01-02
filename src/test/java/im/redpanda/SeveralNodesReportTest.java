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
  private Level before;

  @BeforeEach
  void listen() {
    before = logger.getLevel();
    logger.setLevel(Level.INFO);
    appender.start();
    logger.addAppender(appender);
  }

  @AfterEach
  void stopListening() {
    logger.removeAppender(appender);
    logger.setLevel(before);
  }

  @Test
  void withKnownNodesItSaysWhatTheSettingIsFor() {
    App.reportSeveralNodes(3, false);

    assertThat(levels).containsExactly(Level.INFO);
  }

  @Test
  void onTheWayIntoThePublicNetworkItWarns() {
    App.reportSeveralNodes(3, true);

    assertThat(levels).containsExactly(Level.INFO, Level.WARN);
  }
}
