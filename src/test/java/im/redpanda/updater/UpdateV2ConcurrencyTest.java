package im.redpanda.updater;

import static im.redpanda.updater.UpdateV2Rig.NEW_JAR;
import static im.redpanda.updater.UpdateV2Rig.PROFILE;
import static im.redpanda.updater.UpdateV2Rig.TS;
import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.Command;
import im.redpanda.core.LocalSettings;
import im.redpanda.core.UpdateRecord;
import im.redpanda.crypto.policy.UpdateStatement.Artifact;
import im.redpanda.identity.NodeId;
import im.redpanda.transport.InboundCommandProcessor;
import im.redpanda.transport.Peer;
import im.redpanda.transport.PeerTestSupport;
import im.redpanda.updater.UpdateV2Rig.Node;
import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Several connections and reader threads, and the hold time of a request. */
class UpdateV2ConcurrencyTest {

  @TempDir File directory;

  private static final UpdateRecord JAR = UpdateV2Rig.record(Artifact.NODE_JAR, TS, NEW_JAR);

  private static ByteBuffer offer() {
    return UpdateV2Codec.offer(1, PROFILE, TS, JAR.getDigest(), JAR.getSignatureBlock());
  }

  private static ByteBuffer answer() {
    return UpdateV2Codec.answer(1, PROFILE, TS, NEW_JAR);
  }

  private static void await(BooleanSupplier condition) throws Exception {
    long end = System.nanoTime() + 10_000_000_000L;
    while (!condition.getAsBoolean()) {
      assertThat(System.nanoTime()).isLessThan(end);
      Thread.sleep(20);
    }
  }

  private static boolean requested(Peer peer) {
    return PeerTestSupport.writeBuffer(peer).position() > 0;
  }

  /** Tasks on their own threads, and a request is waited for. */
  private static void realThreads(List<Thread> threads) {
    UpdateTransfer.downloadHoldMillis = 60_000;
    UpdateTransfer.updateTaskPool = task -> threads.add(Thread.ofVirtual().start(task));
  }

  private static void finish(List<Thread> threads) throws InterruptedException {
    for (Thread thread : threads) {
      assertThat(thread.join(java.time.Duration.ofSeconds(10))).isTrue();
    }
  }

  @Test
  void oneDownloadAtATimeAndTheSlotIsFreeAfterADisconnect() throws Exception {
    try (UpdateV2Rig rig = new UpdateV2Rig(directory)) {
      Node node = rig.receiver("b");
      Peer first = node.connect();
      Peer second = node.connect();
      List<Thread> threads = new ArrayList<>();
      realThreads(threads);
      node.receive(first, offer());
      await(() -> requested(first));

      node.receive(second, offer());
      Thread.sleep(300);
      assertThat(requested(second)).isFalse();

      first.disconnect("gone");
      await(() -> requested(second));
      node.receive(second, answer());
      finish(threads);
      assertThat(node.install).hasBinaryContent(NEW_JAR);
      assertThat(rig.awaitRestart()).isTrue();
    }
  }

  /** The second offer waits for the slot and is then no longer newer. */
  @Test
  void theSlotIsFreeAfterTheInstallAndTheSameVersionIsNotRequestedAgain() throws Exception {
    try (UpdateV2Rig rig = new UpdateV2Rig(directory)) {
      Node node = rig.receiver("b");
      Peer first = node.connect();
      Peer second = node.connect();
      List<Thread> threads = new ArrayList<>();
      realThreads(threads);
      node.receive(first, offer());
      await(() -> requested(first));
      node.receive(second, offer());

      node.receive(first, answer());
      finish(threads);

      assertThat(requested(second)).isFalse();
      assertThat(UpdateTransfer.updateDownloadLock.isLocked()).isFalse();
      assertThat(rig.awaitRestart()).isTrue();
    }
  }

  /** A late answer counts; two of them install once. */
  @Test
  void twoAnswersAfterTheHoldTimeInstallOnce() throws Exception {
    try (UpdateV2Rig rig = new UpdateV2Rig(directory)) {
      Node node = rig.receiver("b");
      Peer first = node.connect();
      Peer second = node.connect();
      // the hold time of the rig is zero: each request is given up on at once
      node.receive(first, offer());
      node.receive(second, offer());
      assertThat(requested(first)).isTrue();
      assertThat(requested(second)).isTrue();
      AtomicInteger installs = new AtomicInteger();
      CountDownLatch both = new CountDownLatch(2);
      List<Thread> threads = new ArrayList<>();
      UpdateTransfer.installThreadHookForTests = thread -> installs.incrementAndGet();
      UpdateTransfer.updateTaskPool =
          task ->
              threads.add(
                  Thread.ofVirtual()
                      .start(
                          () -> {
                            both.countDown();
                            try {
                              both.await();
                            } catch (InterruptedException e) {
                              Thread.currentThread().interrupt();
                            }
                            task.run();
                          }));
      try {
        node.receive(first, answer());
        node.receive(second, answer());
        finish(threads);

        assertThat(installs).hasValue(1);
        assertThat(node.install).hasBinaryContent(NEW_JAR);
        assertThat(rig.awaitRestart()).isTrue();
      } finally {
        UpdateTransfer.installThreadHookForTests = thread -> {};
      }
    }
  }

  @Test
  void theAnswerMayBeReadByAnotherReader() throws Exception {
    try (UpdateV2Rig rig = new UpdateV2Rig(directory)) {
      Node node = rig.receiver("b");
      Peer peer = node.connect();
      node.receive(peer, offer());

      // every reader thread has handlers of its own
      ByteBuffer read = ByteBuffer.allocate(1024).put(answer());
      new InboundCommandProcessor(node.context).loopCommands(peer, read, true);

      assertThat(peer.isConnected()).isTrue();
      assertThat(node.install).hasBinaryContent(NEW_JAR);
      assertThat(rig.awaitRestart()).isTrue();
    }
  }

  @Test
  void aRequestDoesNotSurviveAReconnect() throws Exception {
    try (UpdateV2Rig rig = new UpdateV2Rig(directory)) {
      Node node = rig.receiver("b");
      Peer peer = node.connect();
      node.receive(peer, offer());

      node.reconnect(peer);
      node.receive(peer, answer());

      assertThat(peer.isConnected()).isFalse();
      assertThat(node.install).doesNotExist();
    }
  }

  /**
   * A file that cannot be written or moved into place: nothing is recorded, nothing restarts, the
   * download slot is free and the same version can still be installed.
   */
  @ParameterizedTest
  @ValueSource(strings = {"tmp_redpanda.jar", "update"})
  void aFailedInstallChangesNothing(String blocked) throws Exception {
    try (UpdateV2Rig rig = new UpdateV2Rig(directory)) {
      Node node = rig.receiver("b");
      node.context.getLocalSettings().save(node.context.getPort());
      Path settingsFile = LocalSettings.settingsFile(node.context.getPort()).toPath();
      byte[] settings = Files.readAllBytes(settingsFile);
      // a directory with something in it, neither written to nor replaced
      Path obstacle = node.install.toPath().resolveSibling(blocked);
      Files.createDirectory(obstacle);
      Files.createFile(obstacle.resolve("child"));
      Peer peer = node.connect();
      List<Thread> threads = new ArrayList<>();
      realThreads(threads);
      node.receive(peer, offer());
      await(() -> requested(peer));

      node.receive(peer, answer());
      finish(threads);

      assertThat(node.context.getLocalSettings().getUpdateV2()).isNull();
      assertThat(node.context.getLocalSettings().getUpdateTimestamp()).isEqualTo(-1);
      assertThat(settingsFile).hasBinaryContent(settings);
      assertThat(node.jar).hasBinaryContent(UpdateV2Rig.OLD_JAR);
      assertThat(UpdateTransfer.updateDownloadLock.isLocked()).isFalse();
      // the install thread has ended, and a restart would have run on it
      assertThat(rig.restart.getCount()).isEqualTo(1);

      Files.delete(obstacle.resolve("child"));
      Files.delete(obstacle);
      Peer other = node.connect();
      node.receive(other, offer());
      await(() -> requested(other));
      node.receive(other, answer());
      finish(threads);
      assertThat(node.install).hasBinaryContent(NEW_JAR);
      assertThat(rig.awaitRestart()).isTrue();
    }
  }

  /** What is queued for a task is not sent to the connection that replaced the one it was for. */
  @ParameterizedTest
  @ValueSource(strings = {"timestamp answer", "offer", "request", "upload"})
  void nothingGoesToANewConnection(String what) throws Exception {
    try (UpdateV2Rig rig = new UpdateV2Rig(directory)) {
      Node node = what.equals("request") ? rig.receiver("b") : rig.publisher("a");
      Peer peer = node.connect();
      List<Runnable> tasks = new ArrayList<>();
      UpdateTransfer.updateTaskPool = tasks::add;
      switch (what) {
        case "timestamp answer" ->
            node.receive(peer, new byte[] {Command.UPDATE_REQUEST_TIMESTAMP});
        case "offer" ->
            node.receive(
                peer,
                ByteBuffer.allocate(9)
                    .put(Command.UPDATE_ANSWER_TIMESTAMP)
                    .putLong(UpdateV2Codec.V2_MARKER)
                    .array());
        case "request" -> node.receive(peer, offer());
        default -> node.receive(peer, UpdateV2Codec.request(1, PROFILE, TS));
      }
      assertThat(tasks).isNotEmpty();

      node.reconnect(peer);
      tasks.forEach(Runnable::run);

      assertThat(node.sent(peer)).isEmpty();
      assertThat(UpdateTransfer.updateDownloadLock.isLocked()).isFalse();
    }
  }

  /** A peer that answers {@link #isConnected()} as scripted, then truthfully again. */
  private static final class ScriptedPeer extends Peer {
    final Deque<Supplier<Boolean>> answers = new ArrayDeque<>();

    ScriptedPeer() {
      super("127.0.0.1", 1234, new NodeId());
    }

    @Override
    public boolean isConnected() {
      Supplier<Boolean> answer = answers.poll();
      return answer == null ? super.isConnected() : answer.get();
    }
  }

  @Test
  void anUploadIsNotSentToAConnectionThatEndedWhileTheFileWasRead() throws Exception {
    try (UpdateV2Rig rig = new UpdateV2Rig(directory)) {
      Node node = rig.publisher("a");
      ScriptedPeer peer = new ScriptedPeer();
      node.reconnect(peer);
      List<Runnable> tasks = new ArrayList<>();
      UpdateTransfer.updateTaskPool = tasks::add;
      node.receive(peer, UpdateV2Codec.request(1, PROFILE, TS));

      // connected when the upload starts, gone when the frame is ready
      peer.answers.add(() -> true);
      peer.answers.add(() -> false);
      tasks.forEach(Runnable::run);

      assertThat(node.sent(peer)).isEmpty();
    }
  }

  @Test
  void anUploadForAConnectionThatIsGoneDoesNotReadTheFile() throws Exception {
    try (UpdateV2Rig rig = new UpdateV2Rig(directory)) {
      Node node = rig.publisher("a");
      // reading it would be noticed: it is not the signed file
      node.write(node.jar, UpdateV2Rig.OLD_JAR, TS - 500);
      Peer peer = node.connect();
      List<Runnable> tasks = new ArrayList<>();
      UpdateTransfer.updateTaskPool = tasks::add;
      node.receive(peer, UpdateV2Codec.request(1, PROFILE, TS));
      node.reconnect(peer);
      List<String> warnings = new ArrayList<>();
      AbstractAppender appender =
          new AbstractAppender("uploads", null, null, true, Property.EMPTY_ARRAY) {
            @Override
            public void append(LogEvent event) {
              warnings.add(event.getMessage().getFormattedMessage());
            }
          };
      appender.start();
      var logger =
          (org.apache.logging.log4j.core.Logger) LogManager.getLogger(UpdateV2Handler.class);
      logger.addAppender(appender);
      try {
        tasks.forEach(Runnable::run);
      } finally {
        logger.removeAppender(appender);
      }

      assertThat(warnings).isEmpty();
    }
  }

  @Test
  void anUploadThatDoesNotDrainGivesTheNextOneItsTurn() throws Exception {
    try (UpdateV2Rig rig = new UpdateV2Rig(directory)) {
      Node node = rig.publisher("a");
      Peer slow = node.connect();
      Peer next = node.connect();
      // with a second buffer the queued frame counts as not sent yet
      PeerTestSupport.initWriteBufferCrypted(slow, 16);
      List<Thread> threads = new ArrayList<>();
      realThreads(threads);
      UpdateTransfer.uploadHoldMillis = 100;

      try {
        node.receive(slow, UpdateV2Codec.request(1, PROFILE, TS));
        await(() -> requested(slow));
        node.receive(next, UpdateV2Codec.request(1, PROFILE, TS));
        await(() -> requested(next));
      } finally {
        // ends the upload, which would otherwise keep the lock of this JVM
        slow.disconnect("done");
        finish(threads);
      }
    }
  }

  /** A peer that keeps nothing of what is queued for it and never drains. */
  private static final class StuckPeer extends Peer {
    final CountDownLatch waiting = new CountDownLatch(1);

    StuckPeer() {
      super("127.0.0.1", 1234, new NodeId());
    }

    @Override
    public boolean enqueueGrowingFrame(ByteBuffer frame) {
      return true;
    }

    @Override
    public boolean hasQueuedOutboundBytes() {
      waiting.countDown();
      return true;
    }
  }

  private static long usedHeap() {
    System.gc();
    Runtime runtime = Runtime.getRuntime();
    return runtime.totalMemory() - runtime.freeMemory();
  }

  /** A large signed jar; its bytes are unreachable once this has returned. */
  private static void writeLargeJar(Node node, int size) throws IOException {
    byte[] content = new byte[size];
    node.write(node.jar, content, TS - 1_000);
    node.context.getLocalSettings().setUpdateV2(UpdateV2Rig.record(Artifact.NODE_JAR, TS, content));
  }

  /** While the upload lock is held (first value) and after it was released (second). */
  @ParameterizedTest
  @ValueSource(longs = {60_000, 0})
  void aWaitingUploadHoldsNeitherTheFileNorTheFrame(long holdMillis) throws Exception {
    try (UpdateV2Rig rig = new UpdateV2Rig(directory)) {
      int size = 32 * 1024 * 1024;
      Node node = rig.publisher("a");
      writeLargeJar(node, size);
      StuckPeer peer = new StuckPeer();
      node.reconnect(peer);
      List<Thread> threads = new ArrayList<>();
      realThreads(threads);
      UpdateTransfer.uploadHoldMillis = holdMillis;
      long before = usedHeap();

      try {
        node.receive(peer, UpdateV2Codec.request(1, PROFILE, TS));
        assertThat(peer.waiting.await(10, TimeUnit.SECONDS)).isTrue();
        if (holdMillis == 0) {
          await(() -> UpdateTransfer.updateUploadLock.availablePermits() == 1);
        }

        assertThat(usedHeap() - before).isLessThan(size / 2);
      } finally {
        peer.disconnect("done");
        finish(threads);
      }
    }
  }

  /** Its turn is over, but its frame has not left: another one would add to the write buffer. */
  @Test
  void aSlowPeerGetsNoSecondUploadWhileTheFirstIsQueued() throws Exception {
    try (UpdateV2Rig rig = new UpdateV2Rig(directory)) {
      Node node = rig.publisher("a");
      StuckPeer peer = new StuckPeer();
      node.reconnect(peer);
      List<Thread> threads = new ArrayList<>();
      realThreads(threads);
      UpdateTransfer.uploadHoldMillis = 0;

      try {
        node.receive(peer, UpdateV2Codec.request(1, PROFILE, TS));
        assertThat(peer.waiting.await(10, TimeUnit.SECONDS)).isTrue();
        await(() -> UpdateTransfer.updateUploadLock.availablePermits() == 1);
        // time for an upload that does not wait to end
        assertThat(threads.get(0).join(Duration.ofMillis(300))).isFalse();

        node.receive(peer, UpdateV2Codec.request(1, PROFILE, TS));

        assertThat(threads).hasSize(1);
      } finally {
        peer.disconnect("done");
        finish(threads);
      }
    }
  }

  @Test
  void aRequestIsServedAfterAnUploadFailed() throws Exception {
    try (UpdateV2Rig rig = new UpdateV2Rig(directory)) {
      Node node = rig.publisher("a");
      ScriptedPeer peer = new ScriptedPeer();
      node.reconnect(peer);
      List<Runnable> tasks = new ArrayList<>();
      UpdateTransfer.updateTaskPool = tasks::add;
      node.receive(peer, UpdateV2Codec.request(1, PROFILE, TS));
      peer.answers.add(
          () -> {
            throw new IllegalStateException("thrown on purpose");
          });
      tasks.forEach(Runnable::run);
      assertThat(node.sent(peer)).isEmpty();
      assertThat(UpdateTransfer.updateUploadLock.availablePermits()).isEqualTo(1);

      UpdateTransfer.updateTaskPool = UpdateTransfer.SAME_THREAD_TASK_POOL;
      node.receive(peer, UpdateV2Codec.request(1, PROFILE, TS));

      assertThat(node.sent(peer)).isNotEmpty();
    }
  }

  /** A task that failed does not keep the connection from being heard again. */
  @Test
  void anOfferIsTakenAfterTheWorkOnOneFailed() throws Exception {
    try (UpdateV2Rig rig = new UpdateV2Rig(directory)) {
      Node node = rig.receiver("b");
      ScriptedPeer peer = new ScriptedPeer();
      node.reconnect(peer);
      List<Runnable> tasks = new ArrayList<>();
      UpdateTransfer.updateTaskPool = tasks::add;
      node.receive(peer, offer());
      peer.answers.add(
          () -> {
            throw new IllegalStateException("thrown on purpose");
          });
      tasks.forEach(Runnable::run);
      assertThat(requested(peer)).isFalse();
      assertThat(UpdateTransfer.updateDownloadLock.isLocked()).isFalse();

      UpdateTransfer.updateTaskPool = UpdateTransfer.SAME_THREAD_TASK_POOL;
      node.receive(peer, offer());

      assertThat(requested(peer)).isTrue();
    }
  }

  @Test
  void whatOneNodeAskedForIsNotKnownToAnother() throws Exception {
    try (UpdateV2Rig rig = new UpdateV2Rig(directory)) {
      Node a = rig.receiver("a");
      Node b = rig.receiver("b");
      Peer peer = a.connect();
      a.receive(peer, offer());
      assertThat(a.context.getUpdateV2State()).isNotSameAs(b.context.getUpdateV2State());
      assertThat(
              a.context
                  .getUpdateV2State()
                  .slot(peer.getSocketChannel(), Artifact.NODE_JAR)
                  .awaits(PROFILE, TS))
          .isTrue();
      assertThat(
              b.context
                  .getUpdateV2State()
                  .slot(peer.getSocketChannel(), Artifact.NODE_JAR)
                  .awaits(PROFILE, TS))
          .isFalse();
    }
  }
}
