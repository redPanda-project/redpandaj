package im.redpanda.transport;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.Command;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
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

/** A frame that finds no room in the write buffer is warned about, once a minute per peer. */
class PeerDropWarningTest {

  private static final String LOGGER = Peer.class.getName();

  private final List<LogEvent> events = new CopyOnWriteArrayList<>();
  private LoggerContext context;
  private AbstractAppender appender;

  @BeforeEach
  void setUp() {
    context = (LoggerContext) LogManager.getContext(false);
    appender =
        new AbstractAppender("PeerDropWarningTest", null, null, true, Property.EMPTY_ARRAY) {
          @Override
          public void append(LogEvent event) {
            events.add(event.toImmutable());
          }
        };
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
  void theFirstDropWarnsAtOnceAndLaterOnesAreCountedForAMinute() throws Exception {
    Peer peer = new Peer("127.0.0.1", 59558);
    PeerTestSupport.initWriteBuffer(peer, 8);
    // zero is a valid reading of System.nanoTime()
    AtomicLong now = new AtomicLong();
    peer.nanoClock = now::get;

    assertThat(peer.enqueueFrame(Command.KADEMLIA_STORE, new byte[4])).isFalse();
    assertThat(warnings()).hasSize(1);
    assertThat(warnings().getFirst()).contains("1 frame(s)", "needs 9 bytes", "8 free");

    assertThat(peer.enqueueFrame(Command.KADEMLIA_STORE, new byte[4])).isFalse();
    now.set(TimeUnit.MINUTES.toNanos(1) - 1);
    assertThat(peer.tryEnqueueFrame(Command.KADEMLIA_STORE, new byte[4], 1, TimeUnit.SECONDS))
        .isFalse();
    assertThat(warnings()).hasSize(1);

    now.set(TimeUnit.MINUTES.toNanos(1));
    assertThat(peer.enqueueCommand(Command.PING)).isTrue();
    assertThat(peer.enqueueFrame(Command.KADEMLIA_STORE, new byte[5])).isFalse();
    assertThat(warnings()).hasSize(2);
    assertThat(warnings().getLast()).contains("3 frame(s)", "needs 10 bytes", "7 free");
    assertThat(warnings().getLast()).doesNotContain("127.0.0.1");
  }

  @Test
  void aPeerWithoutAWriteBufferIsNotWarnedAbout() {
    Peer peer = new Peer("127.0.0.1", 59558);

    assertThat(peer.enqueueCommand(Command.PING)).isFalse();

    assertThat(warnings()).isEmpty();
  }

  private List<String> warnings() {
    return events.stream()
        .filter(event -> event.getLevel() == Level.WARN)
        .map(event -> event.getMessage().getFormattedMessage())
        .toList();
  }
}
