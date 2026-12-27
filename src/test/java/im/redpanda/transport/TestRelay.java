package im.redpanda.transport;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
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
  private volatile Thread acceptor;
  private final List<Forwarded> forwarded = new CopyOnWriteArrayList<>();

  private static final class Forwarded {
    volatile boolean frozen;
  }

  private final List<Socket> sockets = new CopyOnWriteArrayList<>();

  private volatile int target;

  /** Bytes a second from the target to whoever dialled; 0 for no limit. */
  private volatile int rateFromTarget;

  TestRelay(int target) throws IOException {
    this.target = target;
    listen(0);
  }

  private void listen(int port) throws IOException {
    ServerSocket listening = new ServerSocket(port, 16, InetAddress.getByName("127.0.0.1"));
    server = listening;
    acceptor =
        start(
            () -> {
              while (!listening.isClosed()) {
                try {
                  Socket in = listening.accept();
                  if (listening.isClosed()) {
                    // taken while the relay was closing
                    in.close();
                    return;
                  }
                  Socket out;
                  try {
                    out = new Socket();
                    if (rateFromTarget > 0) {
                      out.setReceiveBufferSize(4096);
                    }
                    out.connect(new InetSocketAddress("127.0.0.1", this.target));
                  } catch (IOException e) {
                    // the node behind refuses: this connection ends, later ones are still taken
                    in.close();
                    continue;
                  }
                  sockets.add(in);
                  sockets.add(out);
                  Forwarded connection = new Forwarded();
                  forwarded.add(connection);
                  int rate = rateFromTarget;
                  start(() -> pump(in, out, connection, 0));
                  start(() -> pump(out, in, connection, rate));
                } catch (IOException e) {
                  return;
                }
              }
            });
  }

  int port() {
    return server.getLocalPort();
  }

  /**
   * Later connections take what the target sends no faster than this: a slow line, with little room
   * on the way.
   */
  void slowFromTarget(int bytesPerSecond) {
    rateFromTarget = bytesPerSecond;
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
    stopListening();
    freeze();
  }

  /** New connections are taken again, at the same port. */
  void up() throws IOException {
    listen(server.getLocalPort());
  }

  /**
   * Returns once the thread that takes connections has ended: each one is forwarded by then or
   * dropped, and no further one can be made. Closing the server socket alone does not wait for
   * that, and a connection could still be taken afterwards.
   */
  private void stopListening() throws IOException {
    server.close();
    try {
      acceptor.join(10_000);
      if (acceptor.isAlive()) {
        throw new IOException("the relay has not stopped taking connections");
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new InterruptedIOException();
    }
  }

  private static Thread start(Runnable task) {
    Thread thread = new Thread(task, "test-relay");
    thread.setDaemon(true);
    thread.start();
    return thread;
  }

  private static void pump(Socket from, Socket to, Forwarded connection, int rate) {
    byte[] buffer = new byte[2048];
    try {
      int read;
      while ((read = from.getInputStream().read(buffer)) >= 0) {
        if (!connection.frozen) {
          to.getOutputStream().write(buffer, 0, read);
        }
        if (rate > 0) {
          Thread.sleep(Math.max(1, read * 1000L / rate));
        }
      }
    } catch (IOException e) {
      // one side has closed
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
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
    stopListening();
    for (Socket socket : sockets) {
      socket.close();
    }
  }
}
