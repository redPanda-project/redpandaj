package im.redpanda.updater;

import static im.redpanda.updater.UpdateV2Rig.NEW_JAR;
import static im.redpanda.updater.UpdateV2Rig.PROFILE;
import static im.redpanda.updater.UpdateV2Rig.TS;
import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.UpdateRecord;
import im.redpanda.crypto.policy.UpdateStatement.Artifact;
import im.redpanda.transport.InboundCommandProcessor;
import im.redpanda.transport.Peer;
import im.redpanda.transport.PeerTestSupport;
import im.redpanda.updater.UpdateV2Rig.Node;
import java.io.File;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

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
