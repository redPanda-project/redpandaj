package im.redpanda;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

import im.redpanda.core.ServerContext;
import im.redpanda.core.UpdateStartup;
import im.redpanda.crypto.provider.bc.BcAlgorithmProvider;
import im.redpanda.testutil.IsolatedNodeClasses;
import im.redpanda.transport.ConnectionHandler;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The start of a node with the protocol 24 switch on reads the seed pins. */
class AppSeedPinStartTest {

  @TempDir Path temp;

  /**
   * In a copy of the node's classes, which reads the switch anew. What comes after the pins is
   * hidden from it, so a start that does not stop at them ends there instead of running a node.
   */
  @Test
  void unreadablePinsStopTheStart() throws Exception {
    System.setProperty("redpanda.protocol24", "true");
    System.setProperty("redpanda.seedPins", "nonsense");
    try (IsolatedNodeClasses isolated =
        IsolatedNodeClasses.withProvider(App.class, BcAlgorithmProvider.class, temp)
            .hiding(UpdateStartup.class.getName())) {
      Class<?> context = isolated.loadClass(ServerContext.class.getName());
      Object serverContext = context.getConstructor().newInstance();
      try {
        assertThatThrownBy(
                () ->
                    isolated.invokeStatic(
                        App.class, "startServer", new Class<?>[] {context}, serverContext))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("cannot read the seed pin");
      } finally {
        closeSockets(isolated, serverContext);
      }
    } finally {
      System.clearProperty("redpanda.protocol24");
      System.clearProperty("redpanda.seedPins");
    }
  }

  /** The listening socket the start has opened. */
  private static void closeSockets(IsolatedNodeClasses isolated, Object context) throws Exception {
    Object handler =
        isolated
            .loadClass(ServerContext.class.getName())
            .getMethod("getConnectionHandler")
            .invoke(context);
    var field = isolated.loadClass(ConnectionHandler.class.getName()).getDeclaredField("selector");
    field.setAccessible(true);
    Selector selector = (Selector) field.get(handler);
    for (SelectionKey key : selector.keys()) {
      key.channel().close();
    }
    selector.close();
  }
}
