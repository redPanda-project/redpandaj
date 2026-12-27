package im.redpanda.transport;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import im.redpanda.core.Command;
import im.redpanda.core.Server;
import im.redpanda.core.ServerContext;
import im.redpanda.crypto.suite.Protocol23Suites;
import im.redpanda.identity.NodeId;
import java.io.IOException;
import java.lang.reflect.Field;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Regression tests for the T50 / REDPANDAJ-2EF readBuffer ownership handoff in {@link
 * ConnectionReaderThread#readConnection(Peer)}: the reader claims {@code peer.readBuffer} under
 * {@code writeBufferLock} (field set to {@code null}) before parsing, so a concurrent {@link
 * Peer#disconnect(String)} — e.g. triggered by {@link Peer#setupConnectionForPeer} during a
 * re-handshake of an existing peer on the IncomingHandler thread — can no longer return the buffer
 * to the {@link ByteBufferPool} while the reader is still flipping/compacting it ("borrowObject
 * found an invalid ByteBuffer", cross-connection buffer reuse).
 *
 * <p>The tests drive the real {@code readConnection} code path over a loopback {@link
 * SocketChannel} pair with real {@link GcmFramedStreams} (same key for both directions, so the test
 * can encrypt frames the peer's receive stream will decrypt — same trick as {@link PeerTest}).
 *
 * <p>A fully concurrent interleaving test (thread A parked inside loopCommands while thread B runs
 * setupConnectionForPeer) is intentionally not attempted: {@code ConnectionReaderThread} creates
 * its {@code InboundCommandProcessor} internally and the command-handler table is private, so there
 * is no seam to deterministically park the parse loop without adding test hooks to production code.
 * Instead these tests pin every state transition of the claim/restore protocol (drain, restore,
 * disconnect-while-claimed, stale-connection drop) deterministically.
 */
class ReadConnectionOwnershipHandoffTest {

  static {
    ByteBufferPool.init();
  }

  private ServerSocketChannel serverSocket;
  private SocketChannel remoteSide;
  private SocketChannel peerSide;

  @BeforeEach
  void setUpChannels() throws IOException {
    serverSocket = ServerSocketChannel.open();
    serverSocket.bind(new InetSocketAddress("127.0.0.1", 0));
    setUpChannels(serverSocket);
  }

  private void setUpChannels(ServerSocketChannel server) throws IOException {
    remoteSide = SocketChannel.open(server.getLocalAddress());
    peerSide = server.accept();
  }

  @AfterEach
  void tearDownChannels() throws IOException {
    for (SocketChannel channel : new SocketChannel[] {remoteSide, peerSide}) {
      if (channel != null && channel.isOpen()) {
        channel.close();
      }
    }
    if (serverSocket != null && serverSocket.isOpen()) {
      serverSocket.close();
    }
  }

  @BeforeEach
  @SuppressWarnings("unchecked")
  void tmpPollute() throws Exception {
    var f = ConnectionReaderThread.class.getDeclaredField("threads");
    f.setAccessible(true);
    var list = (java.util.ArrayList<ConnectionReaderThread>) f.get(null);
    for (int i = 0; i < 31; i++) {
      list.add(ConnectionReaderThread.newUnstartedForTest(new ServerContext(), 0));
    }
    if (Boolean.getBoolean("tmp.shutdown")) {
      im.redpanda.core.Server.setShuttingDown(true);
    }
  }

  private Peer newConnectedPeer() {
    return connect(new Peer("127.0.0.1", 0, new NodeId()));
  }

  private Peer connect(Peer peer) {
    peer.setSocketChannel(peerSide);
    peer.setConnected(true);
    peer.writeBuffer = ByteBuffer.allocate(1024 * 100);
    peer.writeBufferCrypted = ByteBuffer.allocate(1024 * 100);
    peer.setPeerChiperStreams(newStreams());
    return peer;
  }

  private PeerChiperStreams newStreams() {
    // Same 32-byte key for both directions so the peer's receive stream decrypts frames encrypted
    // by its own send stream (loopback test trick, see PeerTest).
    byte[] key = new byte[32];
    return new GcmFramedStreams(Protocol23Suites.link().aead(), key, key);
  }

  /**
   * Streams whose decrypt takes in the input, as the real ones do, runs {@code beforeThrow} and
   * throws {@code failure}.
   */
  private static PeerChiperStreams failingStreams(Runnable beforeThrow, Throwable failure) {
    return new PeerChiperStreams() {
      @Override
      public void encrypt(ByteBuffer input, ByteBuffer output) {
        throw new UnsupportedOperationException();
      }

      @Override
      public void decrypt(ByteBuffer input, ByteBuffer output) throws PeerProtocolException {
        input.position(input.limit());
        beforeThrow.run();
        if (failure instanceof PeerProtocolException e) {
          throw e;
        }
        if (failure instanceof Error e) {
          throw e;
        }
        throw (RuntimeException) failure;
      }
    };
  }

  private ConnectionReaderThread newUnstartedReaderThread() {
    return ConnectionReaderThread.newUnstartedForTest(
        new ServerContext(), ConnectionReaderThread.STD_TIMEOUT);
  }

  private ConnectionReaderThread newReaderThread() {
    return new ConnectionReaderThread(new ServerContext(), ConnectionReaderThread.STD_TIMEOUT);
  }

  /** Encrypts the given plaintext with the peer's (loopback) streams and sends it to the peer. */
  private void sendEncrypted(Peer peer, byte[] plaintext) throws IOException {
    ByteBuffer in = ByteBuffer.allocate(plaintext.length);
    in.put(plaintext);
    in.flip();
    ByteBuffer out = ByteBuffer.allocate(plaintext.length + 1024);
    peer.getPeerChiperStreams().encrypt(in, out);
    out.flip();
    while (out.hasRemaining()) {
      remoteSide.write(out);
    }
  }

  /**
   * Fully drained buffer: after parsing, the claimed buffer must be returned to the pool and the
   * field must stay {@code null}. The LIFO pool handing back the very same instance on the next
   * borrow proves the return actually happened (and happened exactly once — a double return would
   * throw an IllegalStateException out of readConnection).
   */
  @Test
  void drainedBufferIsReturnedToPoolAndFieldStaysNull() throws Exception {
    Peer peer = newConnectedPeer();
    ByteBuffer preBorrowed = ByteBufferPool.borrowObject(1024);
    peer.readBuffer = preBorrowed;

    sendEncrypted(peer, new byte[] {Command.PONG, Command.PONG, Command.PONG});

    int read = newReaderThread().readConnection(peer);

    assertThat(read).isGreaterThan(0);
    assertThat(peer.lastCommand).isEqualTo(Command.PONG);
    assertThat(peer.readBuffer)
        .as("a fully drained buffer must be returned to the pool, not kept in the field")
        .isNull();
    // LIFO pool: the instance we just returned is the first one handed out again, in pristine
    // state. This asserts the buffer really went back to the pool exactly once.
    ByteBuffer reBorrowed = ByteBufferPool.borrowObject(1024);
    assertThat(reBorrowed).isSameAs(preBorrowed);
    assertThat(reBorrowed.position()).isZero();
    assertThat(reBorrowed.limit()).isEqualTo(reBorrowed.capacity());
    ByteBufferPool.returnObject(reBorrowed);
  }

  /**
   * Unparsed rest bytes of a half-received command: the claimed buffer must be restored into {@code
   * peer.readBuffer} (same instance, bytes preserved) so the next read can complete the command.
   */
  @Test
  void bufferWithLeftoverBytesIsRestoredIntoField() throws Exception {
    Peer peer = newConnectedPeer();
    ByteBuffer preBorrowed = ByteBufferPool.borrowObject(1024);
    peer.readBuffer = preBorrowed;

    // SEND_PEERLIST announces a 100-byte payload that never arrives -> parseCommand returns 0,
    // the command byte + length header (5 bytes) remain unparsed in the buffer.
    byte[] partialCommand = new byte[5];
    ByteBuffer header = ByteBuffer.wrap(partialCommand);
    header.put(Command.SEND_PEERLIST);
    header.putInt(100);
    sendEncrypted(peer, partialCommand);

    int read = newReaderThread().readConnection(peer);

    assertThat(read).isGreaterThan(0);
    assertThat(peer.readBuffer)
        .as("leftover bytes of a half command must be restored into the field")
        .isSameAs(preBorrowed);
    assertThat(peer.readBuffer.position())
        .as("the 5 header bytes must still be buffered (write mode)")
        .isEqualTo(5);
    assertThat(peer.isConnected()).isTrue();

    // cleanup: hand the buffer back via the production path
    peer.disconnect("test cleanup");
    assertThat(peer.readBuffer).isNull();
  }

  /**
   * Handler disconnects the peer mid-parse (here: unknown command byte, REDPANDAJ-2E0 behavior)
   * while the buffer is claimed: {@link Peer#disconnect(String)} must not return the claimed buffer
   * (the field is {@code null}), and afterwards readConnection itself must return it exactly once —
   * the pre-2EF code raced exactly here. A double return would throw an IllegalStateException from
   * the pool and fail this test.
   */
  @Test
  void disconnectWhileBufferClaimedReturnsBufferExactlyOnce() throws Exception {
    Peer peer = newConnectedPeer();
    ByteBuffer preBorrowed = ByteBufferPool.borrowObject(1024);
    peer.readBuffer = preBorrowed;

    sendEncrypted(peer, new byte[] {0}); // unknown command -> handler disconnects the peer

    int read = newReaderThread().readConnection(peer);

    assertThat(read).isGreaterThan(0);
    assertThat(peer.isConnected()).isFalse();
    assertThat(peerSide.isOpen()).isFalse();
    assertThat(peer.readBuffer)
        .as("after a mid-parse disconnect nothing may be left in the field")
        .isNull();
    // the reader (not disconnect) must have returned the claimed buffer to the pool, valid
    ByteBuffer reBorrowed = ByteBufferPool.borrowObject(1024);
    assertThat(reBorrowed).isSameAs(preBorrowed);
    assertThat(reBorrowed.position()).isZero();
    ByteBufferPool.returnObject(reBorrowed);
  }

  /**
   * A connection swapped in while the commands of a read are handled is not affected by an unknown
   * command further back in that read, and gets none of its remaining bytes.
   */
  @Test
  void unknownCommandLeavesConnectionSwappedInDuringDispatchAlone() throws Exception {
    Runnable[] onPong = new Runnable[1];
    Peer peer =
        connect(
            new Peer("127.0.0.1", 0, new NodeId()) {
              @Override
              public void setLastPongReceived(long lastPongReceived) {
                super.setLastPongReceived(lastPongReceived);
                Runnable action = onPong[0];
                if (action != null) {
                  onPong[0] = null;
                  action.run();
                }
              }
            });
    PeerChiperStreams freshStreams = newStreams();
    ByteBuffer freshReadBuffer = ByteBufferPool.borrowObject(1024);
    try (SocketChannel fresh = SocketChannel.open()) {
      PeerInHandshake handshake =
          new PeerInHandshake("127.0.0.1", fresh) {
            @Override
            public PeerChiperStreams getPeerChiperStreams() {
              return freshStreams;
            }
          };
      handshake.lightClient = true;
      onPong[0] =
          () -> {
            peer.setupConnectionForPeer(handshake);
            peer.readBuffer = freshReadBuffer;
          };
      sendEncrypted(peer, new byte[] {Command.PONG, 0, Command.PONG});

      newUnstartedReaderThread().readConnection(peer);

      assertThat(onPong[0]).as("the swap has run").isNull();
      assertThat(peerSide.isOpen()).isFalse();
      assertThat(peer.isConnected()).isTrue();
      assertThat(fresh.isOpen()).isTrue();
      assertThat(peer.readBuffer).isSameAs(freshReadBuffer);
      assertThat(freshReadBuffer.position()).isZero();

      peer.disconnect("test cleanup");
    }
  }

  /**
   * Connection torn down between the socket read and the decrypt (the re-handshake window): the
   * stale ciphertext bytes must be dropped — no decrypt (which would desync the GCM frame nonce
   * counter of a replacement connection, REDPANDAJ-2EE), no borrow, no parse.
   */
  @Test
  void staleBytesAfterDisconnectAreDroppedWithoutDecrypt() throws Exception {
    Peer peer = newConnectedPeer();

    sendEncrypted(peer, new byte[] {Command.PONG});
    // simulate the connection being replaced/torn down after the bytes were read off the socket
    peer.setConnected(false);

    int read = newReaderThread().readConnection(peer);

    assertThat(read).isGreaterThan(0);
    assertThat(peer.readBuffer).as("no buffer may be borrowed for dropped stale bytes").isNull();
    assertThat(peer.lastCommand).as("stale bytes must not be parsed").isEqualTo((byte) 0);
  }

  /** A frame that fails to decrypt closes the connection it was read from. */
  @Test
  void protocolErrorDisconnectsTheConnectionThatWasRead() throws Exception {
    Peer peer = newConnectedPeer();
    // long enough for a whole frame, with a length header no frame may have
    ByteBuffer garbage = ByteBuffer.allocate(64);
    garbage.putInt(-1).position(0);
    while (garbage.hasRemaining()) {
      remoteSide.write(garbage);
    }
    ConnectionReaderThread reader = newUnstartedReaderThread();

    assertThatThrownBy(() -> reader.readConnection(peer)).isInstanceOf(PeerProtocolException.class);

    assertThat(peer.isConnected()).isFalse();
    assertThat(peerSide.isOpen()).isFalse();
  }

  /**
   * Any other failure of the decrypt step closes the connection that was read, returns its buffer
   * once and leaves the reader thread ready for the next peer.
   */
  @Test
  void decryptFailureDisconnectsAndLeavesTheReaderUsable() throws Exception {
    Peer peer = newConnectedPeer();
    RuntimeException failure = new IllegalStateException("test");
    peer.setPeerChiperStreams(failingStreams(() -> {}, failure));
    ByteBuffer preBorrowed = ByteBufferPool.borrowObject(1024);
    peer.readBuffer = preBorrowed;
    remoteSide.write(ByteBuffer.wrap(new byte[] {1}));
    ConnectionReaderThread reader = newUnstartedReaderThread();

    assertThatThrownBy(() -> reader.readConnection(peer)).isSameAs(failure);

    assertThat(peer.isConnected()).isFalse();
    assertThat(peerSide.isOpen()).isFalse();
    assertThat(peer.readBuffer).isNull();
    ByteBuffer reBorrowed = ByteBufferPool.borrowObject(1024);
    assertThat(reBorrowed).isSameAs(preBorrowed);
    assertThat(reBorrowed.position()).isZero();
    ByteBufferPool.returnObject(reBorrowed);

    // the next peer of this reader thread
    remoteSide.close();
    peerSide.close();
    setUpChannels(serverSocket);
    Peer next = newConnectedPeer();
    sendEncrypted(next, new byte[] {Command.PONG});

    assertThat(reader.readConnection(next)).isPositive();
    assertThat(next.lastCommand).isEqualTo(Command.PONG);
    assertThat(next.isConnected()).isTrue();
  }

  /**
   * A connection swapped in after the failed decrypt, before the reader loop sees the error, is not
   * affected by it.
   */
  @Test
  void protocolErrorLeavesConnectionSwappedInBeforeItIsHandledAlone() throws Exception {
    assertSwappedInConnectionSurvives(new PeerProtocolException("test"));
  }

  @Test
  void decryptErrorLeavesConnectionSwappedInBeforeItIsHandledAlone() throws Exception {
    assertSwappedInConnectionSurvives(new AssertionError("test"));
  }

  private void assertSwappedInConnectionSurvives(Throwable failure) throws Exception {
    SwapOnReleaseLock lock = new SwapOnReleaseLock();
    AtomicBoolean swapped = new AtomicBoolean();
    Peer peer =
        connect(
            new Peer("127.0.0.1", 0, new NodeId()) {
              @Override
              ReentrantLock getWriteBufferLock() {
                return lock;
              }
            });
    PeerChiperStreams freshStreams = newStreams();
    try (SocketChannel fresh = SocketChannel.open()) {
      peer.setPeerChiperStreams(
          failingStreams(
              () ->
                  lock.onRelease =
                      () -> {
                        peer.setSocketChannel(fresh);
                        peer.setPeerChiperStreams(freshStreams);
                        peer.setConnected(true);
                        swapped.set(true);
                      },
              failure));
      remoteSide.write(ByteBuffer.wrap(new byte[] {1}));

      runReaderLoopOnce(peer);

      assertThat(swapped).as("the swap has run").isTrue();
      assertThat(peerSide.isOpen()).isFalse();
      assertThat(peer.isConnected()).isTrue();
      assertThat(fresh.isOpen()).isTrue();
      assertThat(peer.getPeerChiperStreams()).isSameAs(freshStreams);
    }
  }

  /**
   * Runs {@link ConnectionReaderThread#run()} on this thread for one queued peer. With a timeout of
   * zero the loop ends as soon as the queue is empty.
   *
   * <p>The loop also depends on state that other tests leave behind in this JVM: it does not read
   * once the shutdown signal is set or too many readers are registered. Both are reset for the run.
   */
  private void runReaderLoopOnce(Peer peer) throws ReflectiveOperationException {
    BlockingQueue<Peer> originalQueue = ConnectionHandler.peersToReadAndParse;
    String threadName = Thread.currentThread().getName();
    // a queue of its own, so that no other reader thread can take the peer
    ConnectionHandler.peersToReadAndParse = new LinkedBlockingQueue<>(List.of(peer));
    boolean wasShuttingDown = Server.isShuttingDown();
    List<ConnectionReaderThread> registered = registeredReaders();
    List<ConnectionReaderThread> saved;
    ConnectionReaderThread.threadLock.lock();
    try {
      saved = new ArrayList<>(registered);
      registered.clear();
    } finally {
      ConnectionReaderThread.threadLock.unlock();
    }
    try {
      Server.setShuttingDown(false);
      ConnectionReaderThread.newUnstartedForTest(new ServerContext(), 0).run();
    } finally {
      Server.setShuttingDown(wasShuttingDown);
      ConnectionReaderThread.threadLock.lock();
      try {
        registered.addAll(saved);
      } finally {
        ConnectionReaderThread.threadLock.unlock();
      }
      ConnectionHandler.peersToReadAndParse = originalQueue;
      ConnectionHandler.doneRead.remove(peer);
      Thread.currentThread().setName(threadName);
    }
  }

  @SuppressWarnings("unchecked")
  private static List<ConnectionReaderThread> registeredReaders()
      throws ReflectiveOperationException {
    Field field = ConnectionReaderThread.class.getDeclaredField("threads");
    field.setAccessible(true);
    return (List<ConnectionReaderThread>) field.get(null);
  }

  /** Runs {@link #onRelease} once, as soon as the current holder has let go of the lock. */
  private static final class SwapOnReleaseLock extends ReentrantLock {
    transient Runnable onRelease;

    @Override
    public void unlock() {
      super.unlock();
      Runnable action = onRelease;
      if (action != null && !isHeldByCurrentThread()) {
        onRelease = null;
        action.run();
      }
    }
  }

  /**
   * Contract of {@link Peer#disconnect(String)} under the handoff: it only returns what is stored
   * in the field. A buffer claimed by a reader (field {@code null}) is left completely untouched —
   * no reset, no pool return.
   */
  @Test
  void disconnectDoesNotTouchClaimedBuffer() {
    Peer peer = new Peer("127.0.0.1", 0, new NodeId());
    peer.setConnected(true);

    ByteBuffer claimed = ByteBufferPool.borrowObject(1024);
    claimed.put((byte) 42); // reader is mid-parse, position 1
    peer.readBuffer = null; // claimed: field is empty

    peer.disconnect("test");

    assertThat(peer.isConnected()).isFalse();
    assertThat(peer.readBuffer).isNull();
    assertThat(claimed.position())
        .as("disconnect must not reset a buffer it does not own via the field")
        .isEqualTo(1);
    // cleanup
    claimed.clear();
    ByteBufferPool.returnObject(claimed);
  }
}
