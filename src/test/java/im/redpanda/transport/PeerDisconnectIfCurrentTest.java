package im.redpanda.transport;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.ServerContext;
import im.redpanda.identity.NodeId;
import java.net.InetSocketAddress;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import org.junit.jupiter.api.Test;

/**
 * The reader thread must not close a connection that was swapped in after it saw the end of the
 * stream of the old one.
 */
class PeerDisconnectIfCurrentTest {

  private final ReentrantLock selectorLock = new ReentrantLock();

  static {
    ByteBufferPool.init();
  }

  @Test
  void readerEofOnOldChannelDoesNotCloseConnectionSwappedInWhileItWaitsForTheLock()
      throws Exception {
    try (ServerSocketChannel server = ServerSocketChannel.open();
        Selector selector = Selector.open();
        SocketChannel fresh = SocketChannel.open()) {
      server.bind(new InetSocketAddress("127.0.0.1", 0));
      SocketChannel old = SocketChannel.open(server.getLocalAddress());
      SocketChannel remote = server.accept();
      old.configureBlocking(false);
      SelectionKey oldKey = old.register(selector, SelectionKey.OP_READ);

      Peer peer = new Peer("127.0.0.1", 0, new NodeId());
      peer.setConnected(true);
      peer.setSocketChannel(old);
      peer.setSelectionKey(oldKey, selectorLock);
      remote.close(); // the reader will read -1 on the old channel
      // the end of the stream may arrive later; the reader would read nothing and not take the lock
      assertThat(selector.select(10_000)).as("the old channel is readable").isEqualTo(1);

      ConnectionReaderThread reader =
          ConnectionReaderThread.newUnstartedForTest(
              new ServerContext(), ConnectionReaderThread.STD_TIMEOUT);
      Thread readerThread =
          new Thread(
              () -> {
                try {
                  reader.readConnection(peer);
                } catch (Exception e) {
                  throw new IllegalStateException(e);
                }
              });

      peer.getWriteBufferLock().lock();
      try {
        readerThread.start();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!peer.getWriteBufferLock().hasQueuedThread(readerThread)
            && System.nanoTime() < deadline) {
          Thread.onSpinWait();
        }
        assertThat(peer.getWriteBufferLock().hasQueuedThread(readerThread))
            .as("the reader waits for the lock")
            .isTrue();
        // the selector thread swaps the connection while the reader waits
        peer.setSocketChannel(fresh);
        peer.setConnected(true);
      } finally {
        peer.getWriteBufferLock().unlock();
      }
      readerThread.join(10_000);

      assertThat(readerThread.isAlive()).isFalse();
      assertThat(peer.isConnected()).as("the fresh connection stays alive").isTrue();
      assertThat(fresh.isOpen()).as("the fresh channel stays open").isTrue();
      old.close();
    }
  }
}
