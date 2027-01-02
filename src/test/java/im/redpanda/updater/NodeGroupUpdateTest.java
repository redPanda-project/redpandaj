package im.redpanda.updater;

import static im.redpanda.updater.UpdateV2Rig.NEW_APK;
import static im.redpanda.updater.UpdateV2Rig.NEW_JAR;
import static im.redpanda.updater.UpdateV2Rig.TS;
import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.LocalSettings;
import im.redpanda.core.UpdateRecord;
import im.redpanda.crypto.policy.UpdateStatement.Artifact;
import im.redpanda.updater.UpdateV2Rig.Node;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** The nodes of one process share its jar and apk, and one record of them. */
class NodeGroupUpdateTest {

  @TempDir File directory;

  @Test
  void anUpdateInstalledThroughOneNodeCountsForAll() throws IOException {
    try (UpdateV2Rig rig = new UpdateV2Rig(directory)) {
      AtomicInteger restarts = new AtomicInteger();
      UpdateTransfer.restartAction = restarts::incrementAndGet;
      Node first = rig.receiver("first");
      Node second = rig.sibling(first);
      second.use();
      UpdateRecord record = UpdateV2Rig.record(Artifact.NODE_JAR, TS, NEW_JAR);

      new UpdateV2Handler(second.context).install(Artifact.NODE_JAR, record, NEW_JAR);

      LocalSettings recorded = LocalSettings.read(first.context.getPort());
      assertThat(recorded.getUpdateV2().getTimestamp()).isEqualTo(TS);
      assertThat(second.context.getLocalSettings().getUpdateV2()).isNull();
      for (Node node : new Node[] {first, second}) {
        UpdateV2Handler handler = new UpdateV2Handler(node.context);
        assertThat(handler.record(Artifact.NODE_JAR).getTimestamp()).isEqualTo(TS);
        assertThat(handler.floor(Artifact.NODE_JAR)).isEqualTo(TS);
      }
      Files.delete(first.install.toPath());
      new UpdateV2Handler(first.context).install(Artifact.NODE_JAR, record, NEW_JAR);
      assertThat(first.install).doesNotExist();
      assertThat(restarts).hasValue(1);

      // a newer one is installed, but the process is restarting already
      new UpdateV2Handler(first.context)
          .install(
              Artifact.NODE_JAR, UpdateV2Rig.record(Artifact.NODE_JAR, TS + 1, NEW_JAR), NEW_JAR);
      assertThat(first.install).exists();
      assertThat(restarts).hasValue(1);
    }
  }

  /** The older install is held inside; the newer one, through the other node, has to wait. */
  @Test
  @Timeout(60)
  void twoNodesInstallOneAfterTheOther() throws Exception {
    Consumer<Thread> hookBefore = UpdateTransfer.installThreadHookForTests;
    CountDownLatch inside = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    AtomicBoolean holdFirst = new AtomicBoolean(true);
    try (UpdateV2Rig rig = new UpdateV2Rig(directory)) {
      UpdateTransfer.installThreadHookForTests =
          thread -> {
            if (holdFirst.getAndSet(false)) {
              inside.countDown();
              try {
                release.await();
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
              }
            }
          };
      Node first = rig.receiver("first");
      Node second = rig.sibling(first);
      second.use();
      byte[] signature = new byte[UpdateTransfer.SIGNATURE_LEN];
      Thread older =
          new Thread(
              () ->
                  new JarUpdateHandler(first.context)
                      .installJarUpdate(TS - 1, signature, UpdateV2Rig.OLD_JAR));
      Thread newer =
          new Thread(
              () -> new JarUpdateHandler(second.context).installJarUpdate(TS, signature, NEW_JAR));
      older.start();
      inside.await();
      newer.start();
      while (newer.isAlive() && !UpdateTransfer.updateInstallLock.hasQueuedThread(newer)) {
        Thread.onSpinWait();
      }
      release.countDown();
      older.join();
      newer.join();

      assertThat(first.install).hasBinaryContent(NEW_JAR);
      assertThat(first.context.getLocalSettings().getUpdateTimestamp()).isEqualTo(TS);
    } finally {
      release.countDown();
      UpdateTransfer.installThreadHookForTests = hookBefore;
    }
  }

  @Test
  void aRestartWhichDoesNotComeToRunCanBeAskedAgain() throws Exception {
    try (UpdateV2Rig rig = new UpdateV2Rig(directory)) {
      Node first = rig.receiver("first");
      Node second = rig.sibling(first);
      UpdateTransfer.restartDelayMillis = 60_000;

      Thread waiting = UpdateTransfer.restartSoon(first.context);
      assertThat(UpdateTransfer.restartSoon(second.context)).isNull();
      waiting.interrupt();
      waiting.join();

      Thread again = UpdateTransfer.restartSoon(second.context);
      assertThat(again).isNotNull();
      again.interrupt();
      again.join();
    }
  }

  /** Protocol 23: the floor is checked again where the file is installed. */
  @Test
  void theOldInstallTakesNothingTheProcessAlreadyHas() throws IOException {
    try (UpdateV2Rig rig = new UpdateV2Rig(directory)) {
      AtomicInteger restarts = new AtomicInteger();
      UpdateTransfer.restartAction = restarts::incrementAndGet;
      Node first = rig.receiver("first");
      Node second = rig.sibling(first);
      second.use();
      byte[] signature = new byte[UpdateTransfer.SIGNATURE_LEN];

      new JarUpdateHandler(second.context).installJarUpdate(TS, signature, NEW_JAR);
      new ApkUpdateHandler(second.context).installApkUpdate(TS, signature, NEW_APK);

      LocalSettings recorded = LocalSettings.read(first.context.getPort());
      assertThat(recorded.getUpdateTimestamp()).isEqualTo(TS);
      assertThat(recorded.getUpdateAndroidTimestamp()).isEqualTo(TS);

      Files.delete(first.install.toPath());
      new JarUpdateHandler(first.context).installJarUpdate(TS, signature, NEW_JAR);
      new JarUpdateHandler(first.context).installJarUpdate(TS - 1, signature, NEW_JAR);
      new ApkUpdateHandler(first.context).installApkUpdate(TS - 1, signature, NEW_APK);

      assertThat(first.install).doesNotExist();
      assertThat(LocalSettings.read(first.context.getPort()).getUpdateAndroidTimestamp())
          .isEqualTo(TS);
      assertThat(restarts).hasValue(1);
    }
  }
}
