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
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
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
