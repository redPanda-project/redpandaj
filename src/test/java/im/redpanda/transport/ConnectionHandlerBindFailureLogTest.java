package im.redpanda.transport;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.ServerContext;
import java.net.BindException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.channels.ServerSocketChannel;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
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
import org.junit.jupiter.api.extension.RegisterExtension;

/** T211: a failed bind of the listening socket logs why it failed, then retries as before. */
class ConnectionHandlerBindFailureLogTest {

  @RegisterExtension final ClosedHandlers handlers = new ClosedHandlers();

  private static final String LOGGER = ConnectionHandler.class.getName();

  private final List<LogEvent> events = new CopyOnWriteArrayList<>();
  private LoggerContext context;
  private AbstractAppender appender;
  private ConnectionHandler handler;

  @BeforeEach
  void setUp() {
    handler = handlers.add(new ConnectionHandler(ServerContext.buildDefaultServerContext(), false));
    context = (LoggerContext) LogManager.getContext(false);
    appender =
        new AbstractAppender(
            "ConnectionHandlerBindFailureLogTest", null, null, true, Property.EMPTY_ARRAY) {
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
  void searchingAPortLogsWhyAnOccupiedPortCouldNotBeBound() throws Exception {
    try (ServerSocket occupied = new ServerSocket(0);
        ServerSocketChannel channel = ServerSocketChannel.open()) {
      int port = occupied.getLocalPort();

      int bound = handler.bindToNextAvailablePort(port, channel);

      assertThat(bound).isGreaterThan(port);
      assertThat(bindFailureMessages())
          .anySatisfy(
              message ->
                  assertThat(message)
                      .contains(String.valueOf(port))
                      .contains(BindException.class.getSimpleName()));
    }
  }

  @Test
  void waitingForAFixedPortLogsWhyItCouldNotBeBoundAndBindsOnceItIsFree() throws Exception {
    ServerSocket occupied = new ServerSocket(0);
    int port = occupied.getLocalPort();
    try (ServerSocketChannel channel = ServerSocketChannel.open()) {
      CompletableFuture<Void> binding =
          CompletableFuture.runAsync(() -> handler.bindToSpecificPortWithBlocking(port, channel));
      long deadline = System.currentTimeMillis() + 10_000;
      while (bindFailureMessages().isEmpty() && System.currentTimeMillis() < deadline) {
        Thread.sleep(10);
      }
      occupied.close();
      binding.get(10, TimeUnit.SECONDS);

      assertThat(((InetSocketAddress) channel.getLocalAddress()).getPort()).isEqualTo(port);
      assertThat(bindFailureMessages())
          .first()
          .satisfies(
              message ->
                  assertThat(message)
                      .contains(String.valueOf(port))
                      .contains(BindException.class.getSimpleName()));
    } finally {
      occupied.close();
    }
  }

  private List<String> bindFailureMessages() {
    return events.stream()
        .map(event -> event.getMessage().getFormattedMessage())
        .filter(message -> message.contains("could not bind"))
        .toList();
  }
}
