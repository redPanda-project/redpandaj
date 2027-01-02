package im.redpanda.updater;

import im.redpanda.core.Command;
import im.redpanda.core.NodeGroup;
import im.redpanda.core.ServerContext;
import im.redpanda.crypto.policy.UpdateStatement;
import im.redpanda.crypto.policy.UpdateStatement.Artifact;
import im.redpanda.identity.NodeId;
import im.redpanda.ops.Log;
import im.redpanda.ops.Settings;
import im.redpanda.transport.ConnectionReaderThread;
import im.redpanda.transport.Peer;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.concurrent.Executor;
import java.util.concurrent.Semaphore;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * Plumbing shared by the two software-distribution flows (jar and android apk).
 *
 * <p>Extracted verbatim from {@code core.InboundCommandProcessor} by the DDD review's P2 step 3
 * (T116): software distribution is its own bounded context (N-UPDATER) that merely happens to speak
 * commands 9–16 of the peer wire protocol. Nothing here changed behaviourally — same locks, same
 * paths, same log lines, same order.
 */
public final class UpdateTransfer {

  private static final Logger logger = LogManager.getLogger();

  private UpdateTransfer() {}

  /** Ed25519 signatures are fixed-size (64 bytes, no DER framing). */
  public static final int SIGNATURE_LEN = NodeId.SIGNATURE_LEN;

  /** Reject update timestamps further in the future than this (clock-skew / spoofing guard). */
  static final long MAX_FUTURE_SKEW_MS = 24L * 60 * 60 * 1000;

  /**
   * Local file a received android update is written to and that gets uploaded to peers requesting
   * it. Lived on {@code ConnectionReaderThread} before T116, which never used it.
   */
  public static final String ANDROID_UPDATE_FILE =
      System.getProperty("redpanda.android.update.file", "android.apk");

  /**
   * At most one update upload at a time (the upload sleeps and then pushes multiple megabytes into
   * a peer's write buffer). Lived on {@code ConnectionReaderThread} before T116.
   */
  static final Semaphore updateUploadLock = new Semaphore(1);

  /**
   * At most one update download at a time, jar and apk alike. Lived on {@code
   * ConnectionReaderThread} before T116.
   *
   * <p>T121/TD125: the apk download used to serialise on {@link #updateUploadLock} instead — a
   * copy-paste that made every incoming apk offer block all uploads for up to {@link
   * #downloadHoldMillis}, while doing nothing to stop a jar and an apk download from running at
   * once. Both downloads now take this lock, so "one download at a time" actually holds and an
   * upload is never held up by a download.
   */
  static final ReentrantLock updateDownloadLock = new ReentrantLock();

  /**
   * The one executor every update-distribution task runs on — both directions, both artefacts.
   *
   * <p>T121/TD126: the jar download went to {@code Server.threadPool} while the other five tasks
   * went to {@code ConnectionReaderThread.threadPool}. Both are unbounded {@code
   * newVirtualThreadPerTaskExecutor()}s, so the split never caused a stall, but it meant the pool a
   * task lands on depended on which handler queued it, and neither shutdown path covered all six.
   * {@code ConnectionReaderThread.threadPool} wins because these tasks exist to get the blocking
   * disk/socket work <em>off</em> the ConnectionReaderThread that queued them (REDPANDAJ-2DQ), and
   * because it was already carrying five of the six. Routing every submit through this one field is
   * what keeps them from drifting apart again.
   *
   * <p>Declared as an {@link Executor} rather than an {@code ExecutorService}, and not final, for
   * two reasons (T121e). The narrow one: a test can substitute {@link #SAME_THREAD_TASK_POOL},
   * which turns "the handler queued a task" into something that has already finished when {@code
   * parseCommand} returns, so the assertion needs neither polling nor a timeout. The other: {@code
   * submit} returns a {@code Future} that captures whatever the task throws, and nobody here ever
   * looks at one, so the type was promising an error channel that is not read. What actually
   * surfaces a failed task is {@link #reporting(String, Runnable)}, which every call site wraps its
   * task in; {@code execute} says that plainly instead of leaving a second, silent one lying about.
   * Production never assigns this field.
   */
  static Executor updateTaskPool = ConnectionReaderThread.threadPool;

  /**
   * How long a download task keeps {@link #updateDownloadLock} after asking a peer for content —
   * the window in which that peer may deliver before we try another one.
   *
   * <p>Not a constant so tests can shorten it: a test that exercises the download path otherwise
   * leaves the static lock held for a full minute, which the next test in the same Surefire fork
   * then blocks on — which is exactly what went wrong in T121e. Production never writes it.
   */
  static long downloadHoldMillis = 60_000L;

  /**
   * How long an upload of format v2 keeps {@link #updateUploadLock} while its frame is still in the
   * write buffer. Not a constant so tests can shorten it.
   */
  static long uploadHoldMillis = 60_000L;

  /**
   * A direct executor — the task runs on the calling thread, and has finished by the time {@code
   * execute} returns. Tests only; see {@link #updateTaskPool}.
   */
  static final Executor SAME_THREAD_TASK_POOL = Runnable::run;

  /**
   * Invoked to apply an installed update. Default restarts the JVM; tests replace this with a
   * counter so the positive-path test never actually exits the test JVM.
   */
  static Runnable restartAction = () -> System.exit(0);

  /**
   * Test-only hook invoked with the thread that performs the update install disk I/O ({@link
   * JarUpdateHandler#installJarUpdate} / {@link ApkUpdateHandler#installApkUpdate}); lets tests
   * assert the write actually runs off the calling (ConnectionReaderThread, in production) thread
   * (REDPANDAJ-2DQ). No-op in production.
   */
  static java.util.function.Consumer<Thread> installThreadHookForTests = t -> {};

  /**
   * At most one install at a time in the process, of any protocol and through any of its nodes:
   * they share the staging files and the record, and the floor is read and moved under it.
   */
  static final ReentrantLock updateInstallLock = new ReentrantLock();

  /**
   * The delay of {@link #restartSoon(ServerContext)}. Production never writes it; tests set 0,
   * which applies the update on the calling thread, so that "no restart" can be asserted without
   * waiting.
   */
  static long restartDelayMillis = 2_000L;

  /**
   * Restarts the process in two seconds, time for the caller to return and for its log line. Once
   * per process, whichever of its nodes asks; if the restart does not come to run, a later call may
   * ask again.
   *
   * @return the thread that waits for the restart, or null if there is none
   */
  static Thread restartSoon(ServerContext serverContext) {
    NodeGroup group = serverContext.getGroup();
    if (!group.claimRestart()) {
      return null;
    }
    long delay = restartDelayMillis;
    if (delay == 0) {
      restartAction.run();
      return null;
    }
    boolean started = false;
    try {
      Thread waiting =
          Thread.ofVirtual()
              .start(
                  () -> {
                    try {
                      Thread.sleep(delay);
                    } catch (InterruptedException e) {
                      // Preserve the interrupt status and skip the restart instead of silently
                      // continuing as if the delay had completed normally (e.g. on shutdown).
                      Thread.currentThread().interrupt();
                      group.releaseRestart();
                      return;
                    }
                    restartAction.run();
                  });
      started = true;
      return waiting;
    } finally {
      if (!started) {
        group.releaseRestart();
      }
    }
  }

  /** Whether the Ed25519 signature of the commands 12 and 16 is over this timestamp and file. */
  static boolean verifiesOldSignature(long timestamp, byte[] file, byte[] signature) {
    NodeId publicUpdaterKey = Updater.getPublicUpdaterKey();
    return publicUpdaterKey != null
        && publicUpdaterKey.verify(
            ByteBuffer.allocate(8 + file.length).putLong(timestamp).put(file).array(), signature);
  }

  /**
   * Wraps an update-distribution task so unchecked failures are reported instead of vanishing.
   *
   * <p>These tasks go to {@code ExecutorService.submit()} and nobody ever looks at the returned
   * {@code Future}, so any {@code RuntimeException} was swallowed without a log line or a Sentry
   * event. The upload runnables dereference {@code peer.writeBuffer} / {@code
   * peer.writeBufferCrypted} after sleeping up to 60 s, and {@code Peer.disconnect(String)} nulls
   * exactly those fields — a peer disconnecting inside that window produced a silent NPE.
   *
   * <p>This wrapper only makes such a failure visible; it does not make the task bodies safe. Each
   * body is responsible for its own cleanup, and two of them were not: the update-answer-timestamp
   * handlers did {@code lock(); put(); unlock();} with no {@code finally}, so the NPE left {@code
   * writeBufferLock} held forever. That is fixed at the source — see {@link
   * #requestUpdateContent(Peer, byte)} and {@link #appendToWriteBuffer(Peer, ByteBuffer)}, which
   * hold the lock in a {@code try/finally} and abort cleanly when the peer is gone.
   *
   * <p>{@link Error}s are reported and rethrown; only unchecked exceptions are absorbed.
   */
  public static Runnable reporting(String taskName, Runnable task) {
    return () -> {
      try {
        task.run();
      } catch (RuntimeException e) {
        logger.warn("update task '{}' failed", taskName, e);
        Log.sentry(e);
      } catch (Error e) {
        logger.error("update task '{}' failed fatally", taskName, e);
        Log.sentry(e);
        throw e;
      }
    };
  }

  /**
   * The download side of both artefacts: ask one peer for the newer build and hold the download
   * slot for {@link #downloadHoldMillis} so it gets a chance to deliver before we try another one.
   *
   * <p>One method rather than two identical lambdas (T121d): the jar and the apk copy of this block
   * are how the apk download ended up on the upload lock (TD125) and how the two of them ended up
   * on different thread pools (TD126) in the first place. The only difference left is which command
   * byte is sent and which floor is consulted, and both are parameters.
   *
   * @param artefact what appears in the log lines, {@code "jar"} or {@code "android.apk"}
   * @param floor re-read <em>after</em> the lock is taken: whoever held it before us may have
   *     installed something newer, which moves the floor through the recorded timestamp and through
   *     the mtime of the file we now hold
   */
  static Runnable downloadTask(
      String artefact,
      Peer peer,
      byte requestCommand,
      long offeredTimestamp,
      java.util.function.LongSupplier floor) {
    return () -> {
      updateDownloadLock.lock();
      try {
        if (offeredTimestamp <= floor.getAsLong()) {
          logger.debug(
              "{} offer {} is no longer newer than us after waiting for the download slot",
              artefact,
              offeredTimestamp);
          return;
        }
        if (!requestUpdateContent(peer, requestCommand)) {
          // requestUpdateContent already logs why; do not claim a request we did not send.
          return;
        }
        // info: the first line of an update actually happening on this node and the anchor for
        // the deploy watch. After the request is queued, so it never reports a download that
        // never started.
        logger.info(
            "our {} is outdated, requested the {} build from {}",
            artefact,
            offeredTimestamp,
            peer.getNodeId());
        try {
          Thread.sleep(downloadHoldMillis);
        } catch (InterruptedException ignored) {
        }
      } finally {
        // unlock first: a throwing log call must not leave the slot held (TD134).
        updateDownloadLock.unlock();
        logger.debug("{} download slot released, another peer may serve us now", artefact);
      }
    };
  }

  /**
   * Writes a single update-request command byte into the peer's write buffer.
   *
   * <p>{@code Peer.disconnect(String)} nulls {@code writeBuffer} while holding {@code
   * writeBufferLock}, so the field is re-read and checked under that lock — which is what {@link
   * Peer#enqueueCommand(byte)} does (T115: the locking used to be spelled out at this call site,
   * and the version before that did {@code lock(); put(); unlock();} with no {@code finally}, so a
   * disconnect in that window did not only NPE, it left the lock permanently held).
   *
   * @return {@code true} if the command was queued, {@code false} if the peer is gone or its write
   *     buffer is full
   */
  public static boolean requestUpdateContent(Peer peer, byte command) {
    byte answer =
        command == Command.ANDROID_UPDATE_REQUEST_CONTENT
            ? Command.ANDROID_UPDATE_ANSWER_CONTENT
            : Command.UPDATE_ANSWER_CONTENT;
    // the wait starts in the same step as the request, see Peer#enqueueUpdateContentRequest
    if (!peer.enqueueUpdateContentRequest(command, answer, CONTENT_WAIT_NANOS)) {
      logger.info(
          "could not request the update: peer disconnected or its write buffer is full, aborting");
      return false;
    }
    return true;
  }

  /**
   * Largest update content (jar or apk, format of commands 12 and 16) that is accepted: the same as
   * in format v2. It fits into the read buffer together with what arrives behind it.
   */
  static final int MAX_CONTENT_BYTES = UpdateStatement.MAX_FILE_BYTES;

  /**
   * Largest update content that is accepted from a peer we did not ask for it; larger is skipped.
   */
  static final int MAX_UNREQUESTED_CONTENT_BYTES = 64 * 1024;

  /**
   * How long a request for update content stays open. Long, since a sender serves one upload at a
   * time and may answer only after those of many slow peers.
   */
  static final long CONTENT_WAIT_NANOS = java.util.concurrent.TimeUnit.HOURS.toNanos(2);

  /**
   * Checks the length announced in the head of command 12 or 16. A negative length and one above
   * {@link #MAX_CONTENT_BYTES} disconnect the peer. A large content this node did not ask for is
   * skipped: a sender may answer late, and this node may have restarted meanwhile.
   *
   * @param frameLength the length of the whole frame
   * @return -1 to read the content; otherwise what the handler returns: 0 if the peer is
   *     disconnected, the frame length if the content is skipped
   */
  static int refuseContent(Peer peer, byte answerCommand, int length, int frameLength) {
    if (length < 0 || length > MAX_CONTENT_BYTES) {
      peer.disconnectForLimit("update content length " + length);
      return 0;
    }
    if (length > MAX_UNREQUESTED_CONTENT_BYTES && !peer.isAwaitingUpdateContent(answerCommand)) {
      peer.logLimit("skipping a frame of", "unrequested update content of " + length + " bytes");
      return frameLength;
    }
    return -1;
  }

  /**
   * Whether the file of command 12 or 16 is small enough for a receiver to take it. Asked before
   * the file is read.
   */
  static boolean fitsIntoContent(Path path) throws IOException {
    long size = Files.size(path);
    if (size <= MAX_CONTENT_BYTES) {
      return true;
    }
    logger.warn(
        "not uploading {}: {} bytes are above the limit of {}", path, size, MAX_CONTENT_BYTES);
    return false;
  }

  /**
   * Runs an upload of command 11 or 15, at most one per connection and artifact: until the frame
   * has left the write buffer, further requests are dropped. Every connection of a peer has its own
   * slot (the one of format v2), so a new connection is served at once.
   *
   * @param connection the connection the request came from; {@code null} only for a peer without a
   *     socket, which cannot send a request outside of tests
   * @param queueFrame reads and queues the file, and says whether it did; nothing of the file may
   *     be reachable once it has returned
   */
  static void upload(
      ServerContext serverContext,
      Artifact artifact,
      Peer peer,
      SocketChannel connection,
      String taskName,
      BooleanSupplier queueFrame) {
    UpdateV2State.Slot slot =
        connection == null ? null : serverContext.getUpdateV2State().slot(connection, artifact);
    if (slot != null && !slot.beginUpload()) {
      return;
    }
    updateTaskPool.execute(
        reporting(
            taskName,
            () -> {
              try {
                if (queueFrame.getAsBoolean() && connection != null) {
                  awaitUploaded(peer, connection);
                }
              } finally {
                if (slot != null) {
                  slot.endUpload();
                }
              }
            }));
  }

  /** Waits until a queued upload has left the write buffer, then gives back the room it took. */
  static void awaitUploaded(Peer peer, SocketChannel connection) {
    awaitSent(peer, connection, Long.MAX_VALUE);
    peer.shrinkWriteBuffer(connection);
  }

  /** Waits until nothing is queued any more, the connection ends or the time is up. */
  static void awaitSent(Peer peer, SocketChannel connection, long maxNanos) {
    long start = System.nanoTime();
    while (sameConnection(peer, connection)
        && peer.hasQueuedOutboundBytes()
        && System.nanoTime() - start < maxNanos) {
      try {
        Thread.sleep(1000);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return;
      }
    }
  }

  static boolean sameConnection(Peer peer, SocketChannel connection) {
    return peer.isConnected() && peer.getSocketChannel() == connection;
  }

  /**
   * {@link #appendToWriteBuffer(Peer, ByteBuffer)}, but only into the connection the frame was made
   * for.
   */
  static boolean appendToWriteBuffer(Peer peer, SocketChannel connection, ByteBuffer frame) {
    if (!peer.enqueueGrowingFrame(frame, connection)) {
      logger.info("peer disconnected before the update could be uploaded, aborting");
      return false;
    }
    return true;
  }

  /**
   * Appends a fully built update frame to the peer's write buffer, growing the buffer if needed.
   *
   * <p>Same re-read-under-the-lock contract as {@link #requestUpdateContent(Peer, byte)}: the frame
   * is built after a {@code Thread.sleep} and a multi-megabyte disk read, so the peer may well be
   * gone by the time we get here. Dereferencing the nulled {@code writeBuffer} raised an NPE inside
   * a {@code Runnable} whose {@code Future} nobody observes — no log, no Sentry. The growth policy
   * itself is {@link Peer#enqueueGrowingFrame(ByteBuffer)}'s (T115).
   *
   * @return {@code true} if the frame was queued, {@code false} if the peer is gone
   */
  public static boolean appendToWriteBuffer(Peer peer, ByteBuffer frame) {
    if (!peer.enqueueGrowingFrame(frame)) {
      logger.info("peer disconnected before the update could be uploaded, aborting");
      return false;
    }
    return true;
  }

  /** System property overriding {@link #updateJarPath()}; used by tests to avoid CWD sharing. */
  static final String JAR_PATH_PROPERTY = "redpanda.update.jar.path";

  /** System property overriding {@link #updateApkPath()}; used by tests to avoid CWD sharing. */
  static final String APK_PATH_PROPERTY = "redpanda.update.apk.path";

  /**
   * System property overriding {@link #updateInstallPath()}; used by tests to avoid CWD sharing.
   */
  static final String INSTALL_PATH_PROPERTY = "redpanda.update.install.path";

  /**
   * Path of the local redpanda.jar that gets uploaded to peers requesting it. Defaults to the usual
   * seed-node vs. client layout, overridable via {@value #JAR_PATH_PROPERTY} (tests only, so
   * Surefire forks sharing the working directory don't collide).
   */
  static Path updateJarPath() {
    return updateJarPath(Settings.isSeedNode());
  }

  /** {@link #updateJarPath()} of a node that is a seed node or not. */
  static Path updateJarPath(boolean seedNode) {
    Path override = pathOverride(JAR_PATH_PROPERTY);
    if (override != null) {
      return override;
    }
    return seedNode ? Path.of("target/redpanda.jar") : Path.of("redpanda.jar");
  }

  /**
   * Path of the local android.apk that gets uploaded to peers requesting it / that a received
   * update is written to. Defaults to {@link #ANDROID_UPDATE_FILE}, overridable via {@value
   * #APK_PATH_PROPERTY} (tests only).
   */
  static Path updateApkPath() {
    Path override = pathOverride(APK_PATH_PROPERTY);
    if (override != null) {
      return override;
    }
    return Path.of(ANDROID_UPDATE_FILE);
  }

  /**
   * Destination a received-and-verified jar update is installed to (the {@code update} file the
   * restart shell script picks up). Defaults to the CWD-relative {@code update} file, overridable
   * via {@value #INSTALL_PATH_PROPERTY} (tests only, so Surefire forks sharing the working
   * directory don't collide).
   */
  static Path updateInstallPath() {
    Path override = pathOverride(INSTALL_PATH_PROPERTY);
    if (override != null) {
      return override;
    }
    return Path.of("update");
  }

  /**
   * Staging file a jar update is written to before being moved to the given install destination.
   * Derived as a sibling of that destination so the {@code Files.move} never crosses a filesystem
   * boundary (and so a test override relocates both files together). Takes the already-resolved
   * install path instead of re-reading the system property, so a property change mid-install (e.g.
   * a test cleaning up after a timeout) cannot make the tmp file and the move destination diverge.
   */
  static Path updateInstallTmpPath(Path installPath) {
    return installPath.resolveSibling("tmp_redpanda.jar");
  }

  /**
   * Staging file a received apk is written to before being moved onto the given destination. Same
   * contract as {@link #updateInstallTmpPath(Path)}: a sibling of the destination, so the {@code
   * Files.move} stays within one filesystem and is therefore atomic, and derived from the
   * already-resolved destination rather than from the system property again.
   *
   * <p>The destination file name is part of the staging name (unlike the jar's fixed {@code
   * tmp_redpanda.jar}) because the apk path is <em>not</em> redirected per test: Surefire hands
   * each of the 8 forks its own {@code target/android-N.apk} via {@code
   * redpanda.android.update.file}, and a shared {@code target/tmp_android.apk} would put the forks
   * back on one file — exactly the collision that made the update tests flaky before T70.
   */
  static Path updateApkTmpPath(Path apkPath) {
    return apkPath.resolveSibling("tmp_" + apkPath.getFileName());
  }

  /**
   * Publishes a fully written staging file onto its destination, atomically where the filesystem
   * can do it.
   *
   * <p>{@code Files.move} with {@code REPLACE_EXISTING} alone is <em>not</em> guaranteed to be
   * atomic — a provider may implement it as copy+delete even within one directory, which would put
   * the "destination is truncated while the install runs" window (TD127) straight back. {@code
   * ATOMIC_MOVE} asks for the rename that has no such window; it can only fail here for a
   * filesystem that does not offer one at all (both paths are siblings, so this never crosses a
   * device), and for that case the replacing move is still strictly better than writing the
   * destination directly.
   *
   * <p>{@code ATOMIC_MOVE} implies replacement, so the two options are not combined: {@code
   * Files.move} ignores every other option when it is present.
   */
  static void publishStagedFile(Path staging, Path destination) throws IOException {
    try {
      Files.move(staging, destination, StandardCopyOption.ATOMIC_MOVE);
    } catch (AtomicMoveNotSupportedException | UnsupportedOperationException e) {
      logger.warn(
          "no atomic move available for {}, falling back to a replacing move", destination, e);
      Files.move(staging, destination, StandardCopyOption.REPLACE_EXISTING);
    }
  }

  /**
   * Reads a path-override system property, ignoring it (falling back to the caller's default) when
   * it is blank or not a valid path, so a misconfigured test property can't crash the update
   * handlers with an unchecked {@link java.nio.file.InvalidPathException}.
   */
  private static Path pathOverride(String property) {
    String value = System.getProperty(property);
    if (value == null || value.isBlank()) {
      return null;
    }
    try {
      return Path.of(value);
    } catch (java.nio.file.InvalidPathException e) {
      logger.warn("ignoring invalid {} override: {}", property, value);
      return null;
    }
  }
}
