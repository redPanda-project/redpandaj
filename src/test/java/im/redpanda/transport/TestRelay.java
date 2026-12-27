package im.redpanda.transport;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * A second address of a node: forwards every connection to its port. A connection that is frozen
 * stays open and forwards nothing, which is what the other side sees of a host that is gone without
 * a reset.
 */
final class TestRelay implements AutoCloseable {

  private volatile ServerSocket server;
  private final List<Forwarded> forwarded = new CopyOnWriteArrayList<>();

  private static final class Forwarded {
    volatile boolean frozen;
  }

  private final List<Socket> sockets = new CopyOnWriteArrayList<>();

  private volatile int target;

  TestRelay(int target) throws IOException {
    this.target = target;
    listen(0);
  }

  private void listen(int port) throws IOException {
    ServerSocket listening = new ServerSocket(port, 16, InetAddress.getByName("127.0.0.1"));
    server = listening;
    start(
        () -> {
          while (!listening.isClosed()) {
            try {
              Socket in = listening.accept();
              Socket out = new Socket("127.0.0.1", this.target);
              sockets.add(in);
              sockets.add(out);
              Forwarded connection = new Forwarded();
              forwarded.add(connection);
              start(() -> pump(in, out, connection));
              start(() -> pump(out, in, connection));
            } catch (IOException e) {
              return;
            }
          }
        });
  }

  int port() {
    return server.getLocalPort();
  }

  /** Later connections go to another node: it has taken the address over. */
  void retarget(int port) {
    target = port;
  }

  /** Freezes the connections that stand now; later ones are forwarded. */
  void freeze() {
    forwarded.forEach(connection -> connection.frozen = true);
  }

  /**
   * The network is gone: the connections that stand freeze and new ones are refused until {@link
   * #up()}.
   */
  void down() throws IOException {
    freeze();
    server.close();
  }

  /** New connections are taken again, at the same port. */
  void up() throws IOException {
    listen(server.getLocalPort());
  }

  private static void start(Runnable task) {
    Thread thread = new Thread(task, "test-relay");
    thread.setDaemon(true);
    thread.start();
  }

  private static void pump(Socket from, Socket to, Forwarded connection) {
    byte[] buffer = new byte[4096];
    try {
      int read;
      while ((read = from.getInputStream().read(buffer)) >= 0) {
        if (!connection.frozen) {
          to.getOutputStream().write(buffer, 0, read);
        }
      }
    } catch (IOException e) {
      // one side has closed
    }
    if (!connection.frozen) {
      try {
        from.close();
        to.close();
      } catch (IOException e) {
        // already closed
      }
    }
  }

  @Override
  public void close() throws IOException {
    server.close();
    for (Socket socket : sockets) {
      socket.close();
    }
  }
}
