package im.redpanda.transport;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.ServerContext;
import im.redpanda.ops.Settings;
import java.io.IOException;
import java.net.ServerSocket;
import java.nio.channels.SelectionKey;
import java.nio.channels.ServerSocketChannel;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** A hidden node opens no listening socket; with protocol 24 off there is no hidden node. */
class ListenHiddenV24Test {

  private final ServerContext context = ServerContext.buildDefaultServerContext();
  private final ConnectionHandler handler = new ConnectionHandler(context, false);
  private final int startPort = Settings.STD_PORT;

  /** Takes the start port, so that a node which does bind ends up on another one. */
  private ServerSocket taken;

  @BeforeEach
  void takeThePort() throws IOException {
    taken = new ServerSocket(0);
    Settings.STD_PORT = taken.getLocalPort();
  }

  @AfterEach
  void tearDown() throws IOException {
    Settings.STD_PORT = startPort;
    taken.close();
    for (SelectionKey key : ConnectionHandler.selector.keys()) {
      if (key.channel() instanceof ServerSocketChannel channel
          && channel.socket().getLocalPort() == context.getPort()) {
        channel.close();
      }
    }
    ConnectionHandler.selector.selectNow();
  }

  @Test
  void aHiddenNodeBindsNothingAndKeepsThePortForItsFiles() {
    handler.listen(true, true);

    assertThat(context.isHidden()).isTrue();
    assertThat(context.getPort()).isEqualTo(taken.getLocalPort());
  }

  @Test
  void withProtocol24OffTheSettingDoesNothing() {
    handler.listen(false, true);

    assertThat(context.isHidden()).isFalse();
    assertThat(context.getPort()).isGreaterThan(taken.getLocalPort());
  }
}
