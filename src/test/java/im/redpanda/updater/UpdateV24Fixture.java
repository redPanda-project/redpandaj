package im.redpanda.updater;

import im.redpanda.core.UpdateRecord;
import im.redpanda.crypto.policy.TrustedRoot;
import im.redpanda.crypto.policy.UpdateStatement.Artifact;
import im.redpanda.ops.Settings;
import java.io.File;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

/**
 * What tests of the links need of the updater: the files of this JVM's nodes in one directory, test
 * signatures and the bodies of the commands. TEST ROOTS ONLY.
 */
public final class UpdateV24Fixture implements AutoCloseable {

  /** The timestamp of the signed updates: recent, and behind the files the offering node holds. */
  public static final long TS = UpdateV2Rig.TS;

  public static final int PART_BYTES = UpdateV2Codec.PART_BYTES;

  public final File jar;
  public final File apk;
  public final File install;
  public final CountDownLatch restart = new CountDownLatch(1);
  private final boolean loadUpdatesBefore = Settings.loadUpdates;
  private final Executor poolBefore = UpdateTransfer.updateTaskPool;
  private final long restartDelayBefore = UpdateTransfer.restartDelayMillis;
  private final AtomicInteger tasks = new AtomicInteger();

  public UpdateV24Fixture(File directory) {
    jar = new File(directory, "redpanda.jar");
    apk = new File(directory, "android.apk");
    install = new File(directory, "update");
    System.setProperty(UpdateTransfer.JAR_PATH_PROPERTY, jar.getAbsolutePath());
    System.setProperty(UpdateTransfer.APK_PATH_PROPERTY, apk.getAbsolutePath());
    System.setProperty(UpdateTransfer.INSTALL_PATH_PROPERTY, install.getAbsolutePath());
    UpdateTransfer.restartAction = restart::countDown;
    // no test waits for the delay: the latch opens on the installing thread, after the file and
    // the record are stored
    UpdateTransfer.restartDelayMillis = 0;
    Settings.loadUpdates = true;
    UpdateTransfer.updateTaskPool =
        task -> {
          tasks.incrementAndGet();
          poolBefore.execute(
              () -> {
                try {
                  task.run();
                } finally {
                  tasks.decrementAndGet();
                }
              });
        };
  }

  public static Optional<TrustedRoot> root() {
    return UpdateV2Rig.testRoot();
  }

  public static UpdateRecord record(Artifact artifact, long timestamp, byte[] file) {
    return UpdateV2Rig.record(artifact, timestamp, file);
  }

  /** The files that downloads of the artifact are written to. */
  public List<Path> temporary(Artifact artifact) {
    return UpdateExchangeV24.temporaryFiles(artifact);
  }

  /** Whether every task the updater has handed to its pool has returned. */
  public boolean tasksDone() {
    return tasks.get() == 0;
  }

  /** Runs before each write of a downloaded part. */
  public void onWrite(Consumer<Path> hook) {
    UpdateExchangeV24.writeHookForTests = hook;
  }

  public static byte[] offer(Artifact artifact, UpdateRecord record) {
    return UpdateV2Codec.body(
        UpdateV2Codec.offer(
            artifact.code(),
            record.getRootProfile(),
            record.getTimestamp(),
            record.getDigest(),
            record.getSignatureBlock()));
  }

  public static byte[] request(Artifact artifact, UpdateRecord record) {
    return UpdateV2Codec.body(
        UpdateV2Codec.request(artifact.code(), record.getRootProfile(), record.getTimestamp()));
  }

  public static byte[] part(
      Artifact artifact, UpdateRecord record, int fileLength, int offset, byte[] data) {
    return UpdateV2Codec.part(
        artifact.code(),
        record.getRootProfile(),
        record.getTimestamp(),
        fileLength,
        offset,
        ByteBuffer.wrap(data));
  }

  @Override
  public void close() {
    // never System.exit: a straggling restart must not end the test JVM. Before the delay is back:
    // a delayed restart would read the action only later, in the next test
    UpdateTransfer.restartAction = () -> {};
    UpdateTransfer.restartDelayMillis = restartDelayBefore;
    System.clearProperty(UpdateTransfer.JAR_PATH_PROPERTY);
    System.clearProperty(UpdateTransfer.APK_PATH_PROPERTY);
    System.clearProperty(UpdateTransfer.INSTALL_PATH_PROPERTY);
    Settings.loadUpdates = loadUpdatesBefore;
    UpdateExchangeV24.writeHookForTests = file -> {};
    UpdateTransfer.updateTaskPool = poolBefore;
  }
}
