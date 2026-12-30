package im.redpanda.updater;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.ServerContext;
import im.redpanda.identity.NodeId;
import im.redpanda.transport.Peer;
import im.redpanda.transport.PeerTestSupport;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Commands 11 and 15: at most one open upload per connection and artifact. */
class UpdateUploadLimitTest {

  private static final String JAR_PATH_PROPERTY = "redpanda.update.jar.path";
  private static final String APK_PATH_PROPERTY = "redpanda.update.apk.path";

  private static final int NORMAL_BUFFER = 300 * 1024;
  private static final int FILE_BYTES = 400 * 1024;
  private static final int FRAME_BYTES = 1 + 8 + 4 + NodeId.SIGNATURE_LEN + FILE_BYTES;

  @TempDir Path dir;

  private final List<Peer> peers = new ArrayList<>();
  private final NodeId updaterKey = new NodeId();
  private ServerContext context;
  private JarUpdateHandler jar;
  private ApkUpdateHandler apk;

  @BeforeEach
  void setUp() throws IOException {
    System.setProperty(JAR_PATH_PROPERTY, dir.resolve("redpanda.jar").toString());
    System.setProperty(APK_PATH_PROPERTY, dir.resolve("android.apk").toString());
    Updater.setPublicUpdaterKeyForTests(updaterKey);
    context = ServerContext.buildDefaultServerContext();
    context.getLocalSettings().setUpdateTimestamp(1000L);
    context.getLocalSettings().setUpdateSignature(new byte[NodeId.SIGNATURE_LEN]);
    jar = new JarUpdateHandler(context);
    apk = new ApkUpdateHandler(context);
    Files.write(dir.resolve("redpanda.jar"), new byte[FILE_BYTES]);
    Files.write(dir.resolve("android.apk"), new byte[FILE_BYTES]);
    context.getLocalSettings().setUpdateAndroidTimestamp(1000L);
    context.getLocalSettings().setUpdateAndroidSignature(apkSignature());
  }

  @AfterEach
  void tearDown() {
    peers.forEach(peer -> peer.disconnect("end of test"));
    Updater.resetPublicUpdaterKeyForTests();
    System.clearProperty(JAR_PATH_PROPERTY);
    System.clearProperty(APK_PATH_PROPERTY);
  }

  @Test
  void manyRequestsOnOneConnectionQueueOneFrame() throws Exception {
    Peer peer = connect();

    for (int i = 0; i < 20; i++) {
      jar.handleRequestContent(peer);
    }

    await(() -> queued(peer) > 0);
    Thread.sleep(1500);
    assertThat(queued(peer)).isEqualTo(FRAME_BYTES);
  }

  @Test
  void onceTheFrameIsSentTheBufferShrinksAndANewRequestIsServed() throws Exception {
    Peer peer = connect();
    jar.handleRequestContent(peer);
    await(() -> queued(peer) == FRAME_BYTES);
    assertThat(buffer(peer).capacity()).isGreaterThan(NORMAL_BUFFER);

    send(peer);

    await(() -> buffer(peer).capacity() == NORMAL_BUFFER);
    await(
        () -> {
          jar.handleRequestContent(peer);
          return queued(peer) == FRAME_BYTES;
        });
  }

  @Test
  void theJarAndTheApkAreServedOnTheSameConnection() throws Exception {
    Peer peer = connect();

    // one after the other: the apk upload keeps the lock while its frame is queued
    jar.handleRequestContent(peer);
    await(() -> queued(peer) == FRAME_BYTES);
    apk.handleRequestContent(peer);

    await(() -> queued(peer) == 2 * FRAME_BYTES);
    send(peer);
  }

  @Test
  void anUploadOfAnOldConnectionNeverReachesTheNewOne() throws Exception {
    Peer peer = connect();
    UpdateTransfer.updateUploadLock.acquire();
    try {
      jar.handleRequestContent(peer);
      peer.disconnect("connection lost");
      reconnect(peer);
      jar.handleRequestContent(peer);
    } finally {
      UpdateTransfer.updateUploadLock.release();
    }

    await(() -> queued(peer) > 0);
    Thread.sleep(1500);
    assertThat(queued(peer)).isEqualTo(FRAME_BYTES);
  }

  @Test
  void aNewConnectionIsServedAtOnce() throws Exception {
    Peer peer = connect();
    jar.handleRequestContent(peer);
    await(() -> queued(peer) == FRAME_BYTES);

    peer.disconnect("connection lost");
    reconnect(peer);
    jar.handleRequestContent(peer);

    await(() -> queued(peer) == FRAME_BYTES);
  }

  @Test
  void aFailedUploadDoesNotCount() throws Exception {
    Files.delete(dir.resolve("redpanda.jar"));
    context.getLocalSettings().setUpdateAndroidSignature(new byte[NodeId.SIGNATURE_LEN]);
    Peer peer = connect();
    // on this thread: both have run when the calls return, even if they first wait for the lock
    Executor pool = UpdateTransfer.updateTaskPool;
    UpdateTransfer.updateTaskPool = UpdateTransfer.SAME_THREAD_TASK_POOL;
    try {
      jar.handleRequestContent(peer);
      apk.handleRequestContent(peer);
    } finally {
      UpdateTransfer.updateTaskPool = pool;
    }
    assertThat(queued(peer)).isZero();

    Files.write(dir.resolve("redpanda.jar"), new byte[FILE_BYTES]);
    await(
        () -> {
          jar.handleRequestContent(peer);
          return queued(peer) == FRAME_BYTES;
        });
    context.getLocalSettings().setUpdateAndroidSignature(apkSignature());
    await(
        () -> {
          apk.handleRequestContent(peer);
          return queued(peer) == 2 * FRAME_BYTES;
        });
    send(peer);
  }

  /** A receiver would end the connection at the head of such a frame. */
  @Test
  void aFileAboveTheContentLimitIsNotSentAndGivesTheSlotBack() throws Exception {
    int size = UpdateTransfer.MAX_CONTENT_BYTES + 1;
    Files.write(dir.resolve("redpanda.jar"), new byte[size]);
    Files.write(dir.resolve("android.apk"), new byte[size]);
    context
        .getLocalSettings()
        .setUpdateAndroidSignature(
            updaterKey.sign(ByteBuffer.allocate(8 + size).putLong(1000L).array()));
    Peer peer = connect();

    Executor pool = UpdateTransfer.updateTaskPool;
    UpdateTransfer.updateTaskPool = UpdateTransfer.SAME_THREAD_TASK_POOL;
    try {
      // the task runs here; a frame would be queued and then waited for, so look from outside
      Thread uploads =
          Thread.ofVirtual()
              .start(
                  () -> {
                    jar.handleRequestContent(peer);
                    apk.handleRequestContent(peer);
                  });
      uploads.join(TimeUnit.SECONDS.toMillis(30));
      assertThat(queued(peer)).isZero();
      assertThat(uploads.isAlive()).isFalse();
    } finally {
      UpdateTransfer.updateTaskPool = pool;
      send(peer);
    }

    Files.write(dir.resolve("redpanda.jar"), new byte[FILE_BYTES]);
    jar.handleRequestContent(peer);
    await(() -> queued(peer) == FRAME_BYTES);
    send(peer);
  }

  @Test
  void aBufferIsOnlyReplacedWhenItIsEmptyAndStillOfThatConnection() throws Exception {
    Peer peer = connect();
    SocketChannel first = peer.getSocketChannel();
    UpdateTransfer.appendToWriteBuffer(peer, ByteBuffer.allocate(FILE_BYTES));
    int grown = buffer(peer).capacity();

    peer.shrinkWriteBuffer(first);
    assertThat(buffer(peer).capacity()).as("not empty").isEqualTo(grown);
    assertThat(queued(peer)).isEqualTo(FILE_BYTES);

    send(peer);
    peer.shrinkWriteBuffer(SocketChannel.open());
    assertThat(buffer(peer).capacity()).as("another connection").isEqualTo(grown);
    peer.shrinkWriteBuffer(first);
    assertThat(buffer(peer).capacity()).isEqualTo(NORMAL_BUFFER);
  }

  private byte[] apkSignature() throws IOException {
    return updaterKey.sign(
        ByteBuffer.allocate(8 + FILE_BYTES).putLong(1000L).put(new byte[FILE_BYTES]).array());
  }

  private Peer connect() throws IOException {
    Peer peer = new Peer("127.0.0.1", 1234);
    peers.add(peer);
    reconnect(peer);
    return peer;
  }

  private static void reconnect(Peer peer) throws IOException {
    peer.setSocketChannel(SocketChannel.open());
    PeerTestSupport.initWriteBuffer(peer, NORMAL_BUFFER);
    PeerTestSupport.initWriteBufferCrypted(peer, 64);
    peer.setConnected(true);
  }

  private static ByteBuffer buffer(Peer peer) {
    peer.hasQueuedOutboundBytes(); // takes the lock the uploading thread writes under
    return PeerTestSupport.writeBuffer(peer);
  }

  private static int queued(Peer peer) {
    return buffer(peer).position();
  }

  /** What the selector thread does: everything queued leaves the buffer. */
  private static void send(Peer peer) {
    buffer(peer).clear();
  }

  private static void await(BooleanSupplier condition) throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
    while (!condition.getAsBoolean()) {
      assertThat(System.nanoTime() - deadline).as("timed out").isNegative();
      Thread.sleep(50);
    }
  }
}
