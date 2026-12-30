package im.redpanda.transport;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.Command;
import im.redpanda.core.ServerContext;
import im.redpanda.updater.JarUpdateHandler;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** A disconnect because of a size limit is in the log, as one warning every ten seconds. */
class LimitDisconnectLogTest {

  private final List<LogEvent> warnings = new CopyOnWriteArrayList<>();
  private AbstractAppender appender;

  @BeforeEach
  void setUp() {
    appender =
        new AbstractAppender("LimitDisconnectLogTest", null, null, true, Property.EMPTY_ARRAY) {
          @Override
          public void append(LogEvent event) {
            // only these: a straggler of another test may log at any time
            if (event.getLevel() == Level.WARN
                && event.getMessage().getFormattedMessage().startsWith("disconnecting ")) {
              warnings.add(event.toImmutable());
            }
          }
        };
    appender.start();
    LoggerContext context = (LoggerContext) LogManager.getContext(false);
    context.getConfiguration().getRootLogger().addAppender(appender, Level.WARN, null);
    context.updateLoggers();
  }

  @AfterEach
  void tearDown() {
    LoggerContext context = (LoggerContext) LogManager.getContext(false);
    context.getConfiguration().getRootLogger().removeAppender(appender.getName());
    context.updateLoggers();
    appender.stop();
  }

  private static Peer connectedPeer() {
    Peer peer = new Peer("127.0.0.1", 1234);
    peer.setConnected(true);
    return peer;
  }

  @Test
  void manyDisconnectsForALimitMakeOneWarning() {
    Peer.lastLimitWarning.set(System.nanoTime() - 60_000_000_000L);
    InboundCommandProcessor processor = new InboundCommandProcessor(new ServerContext());
    JarUpdateHandler jar = new JarUpdateHandler(new ServerContext());

    for (int i = 0; i < 20; i++) {
      Peer peer = connectedPeer();
      ByteBuffer content = ByteBuffer.allocate(8 + 4 + 64);
      content.putLong(1L).putInt(40 * 1024 * 1024).put(new byte[64]).flip();
      jar.handleAnswerContent(content, peer);
      assertThat(peer.isConnected()).isFalse();

      Peer other = connectedPeer();
      ByteBuffer frame = ByteBuffer.allocate(4).putInt(-1).flip();
      processor.parseCommand(Command.KADEMLIA_GET, frame, other);
      assertThat(other.isConnected()).isFalse();
    }

    assertThat(warnings).hasSize(1);
  }

  /** A negative length is reported in the same way, for a frame and for update content. */
  @Test
  void aNegativeLengthIsReportedLikeALengthAboveTheLimit() {
    InboundCommandProcessor processor = new InboundCommandProcessor(new ServerContext());
    JarUpdateHandler jar = new JarUpdateHandler(new ServerContext());

    Peer.lastLimitWarning.set(System.nanoTime() - 60_000_000_000L);
    ByteBuffer content = ByteBuffer.allocate(8 + 4 + 64);
    content.putLong(1L).putInt(-1).put(new byte[64]).flip();
    jar.handleAnswerContent(content, connectedPeer());
    assertThat(warnings).hasSize(1);

    Peer.lastLimitWarning.set(System.nanoTime() - 60_000_000_000L);
    processor.parseCommand(
        Command.KADEMLIA_GET, ByteBuffer.allocate(4).putInt(-1).flip(), connectedPeer());
    assertThat(warnings).hasSize(2);
  }
}
