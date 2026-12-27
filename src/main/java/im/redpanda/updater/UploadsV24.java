package im.redpanda.updater;

import static im.redpanda.updater.UpdateTransfer.reporting;

import im.redpanda.core.Command;
import im.redpanda.core.ServerContext;
import im.redpanda.core.UpdateRecord;
import im.redpanda.crypto.identity.Fingerprint;
import im.redpanda.crypto.policy.UpdateStatement;
import im.redpanda.crypto.policy.UpdateStatement.Artifact;
import im.redpanda.ops.Log;
import im.redpanda.ops.SourceRateLimiter;
import im.redpanda.transport.Peer;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.function.LongSupplier;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/** The sending side of {@link UpdateExchangeV24}, which states the rules: offers and uploads. */
final class UploadsV24 {

  private static final Logger logger = LogManager.getLogger();

  /** The next part is read only when at most this waits on the connection. */
  static final int SEND_BELOW_BYTES = 32 * 1024;

  static final int MAX_UPLOADS = 8;

  /**
   * An upload that runs longer than this gives way to a request that finds no slot; no other one
   * does so within this time after it.
   */
  static final Duration DISPLACEABLE_AFTER = Duration.ofMinutes(10);

  /** How often a waiting upload looks at its connection. */
  private static final long WAIT_MILLIS = 5;

  private static final class Upload {
    final Peer peer;
    final Fingerprint node;
    final SourceRateLimiter.Source source;
    final long sinceNanos;
    volatile boolean displaced;

    Upload(Peer peer, long sinceNanos) {
      this.peer = peer;
      this.node = peer.fingerprintOfNodeV24();
      this.source = peer.sourceV24();
      this.sinceNanos = sinceNanos;
    }
  }

  private final ServerContext serverContext;
  private final UpdateV2Handler updates;
  private final LongSupplier nanoClock;

  /** The running uploads, the oldest first. Guarded by this. */
  private final List<Upload> running = new ArrayList<>();

  /** When an upload was displaced last, null before the first time. Guarded by this. */
  private Long displacedNanos;

  UploadsV24(ServerContext serverContext, UpdateV2Handler updates, LongSupplier nanoClock) {
    this.serverContext = serverContext;
    this.updates = updates;
    this.nanoClock = nanoClock;
  }

  /** Offers the peer the artifact, if we hold the file of a signature; reads it. */
  void offer(Artifact artifact, Peer peer) {
    UpdateRecord record = updates.record(artifact);
    Path file = UpdateV2Handler.file(artifact);
    if (record == null || !holds(artifact, file, record)) {
      return;
    }
    byte[] body =
        UpdateV2Codec.body(
            UpdateV2Codec.offer(
                artifact.code(),
                record.getRootProfile(),
                record.getTimestamp(),
                record.getDigest(),
                record.getSignatureBlock()));
    if (!peer.fitsFrame(Command.UPDATE_V2_OFFER, body.length)) {
      logger.warn("our {} signature is too long to be offered on protocol 24", artifact);
      return;
    }
    peer.enqueueFrame(Command.UPDATE_V2_OFFER, body);
  }

  /** Whether the file is the one of the record. */
  private boolean holds(Artifact artifact, Path file, UpdateRecord record) {
    if (!Files.isReadable(file)) {
      return false;
    }
    try {
      byte[] digest =
          serverContext
              .getUpdateV2State()
              .digest(
                  artifact,
                  file,
                  () -> serverContext.getUpdateVerifier().digest(Files.readAllBytes(file)));
      return Arrays.equals(digest, record.getDigest());
    } catch (IOException e) {
      logger.warn("could not read {} to offer it", file, e);
      return false;
    }
  }

  /**
   * The peer asks for the version of the record, which is the one we offer. A request without a
   * slot is skipped.
   *
   * @return whether an upload was started
   */
  boolean requested(Peer peer, Artifact artifact, UpdateRecord record) {
    Upload upload = admit(peer);
    if (upload == null) {
      return false;
    }
    UpdateTransfer.updateTaskPool.execute(
        reporting("update-v24-upload", () -> upload(upload, artifact, record)));
    return true;
  }

  /** One upload for each node and source; null if there is no slot. */
  private synchronized Upload admit(Peer peer) {
    Upload upload = new Upload(peer, nanoClock.getAsLong());
    for (Upload other : running) {
      if (other.node.equals(upload.node) || Objects.equals(other.source, upload.source)) {
        return null;
      }
    }
    if (running.size() == MAX_UPLOADS) {
      if (upload.sinceNanos - running.get(0).sinceNanos <= DISPLACEABLE_AFTER.toNanos()
          || displacedNanos != null
              && upload.sinceNanos - displacedNanos < DISPLACEABLE_AFTER.toNanos()) {
        return null;
      }
      running.remove(0).displaced = true;
      displacedNanos = upload.sinceNanos;
    }
    running.add(upload);
    return upload;
  }

  private void upload(Upload upload, Artifact artifact, UpdateRecord record) {
    Path file = UpdateV2Handler.file(artifact);
    // opened before it is checked, so that a file put in its place is not sent under this record
    try (FileChannel in = FileChannel.open(file, StandardOpenOption.READ)) {
      long size = in.size();
      if (size < 1 || size > UpdateStatement.MAX_FILE_BYTES || !holds(artifact, file, record)) {
        logger.warn("not uploading {}: it is not the file our v2 signature is of", file);
        return;
      }
      sendParts(upload, artifact, record, in, (int) size);
    } catch (IOException e) {
      logger.warn("could not read {} to upload it", file, e);
      Log.sentry(e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    } finally {
      synchronized (this) {
        running.remove(upload);
      }
    }
  }

  private void sendParts(
      Upload upload, Artifact artifact, UpdateRecord record, FileChannel in, int size)
      throws IOException, InterruptedException {
    Peer peer = upload.peer;
    TransferPace pace = new TransferPace(nanoClock.getAsLong());
    ByteBuffer part = ByteBuffer.allocate(UpdateV2Codec.PART_BYTES);
    int offset = 0;
    while (offset < size) {
      String over =
          upload.displaced
              ? "made room for another node"
              : pace.expired(nanoClock.getAsLong(), false).orElse(null);
      if (over != null || !peer.isConnected()) {
        logger.info(
            "upload of our {} to {} given up at {} bytes: {}",
            artifact,
            peer,
            offset,
            over == null ? "closed" : over);
        return;
      }
      if (peer.backlogBytesV24() > SEND_BELOW_BYTES) {
        Thread.sleep(WAIT_MILLIS);
        continue;
      }
      part.clear().limit(Math.min(part.capacity(), size - offset));
      while (part.hasRemaining()) {
        if (in.read(part, (long) offset + part.position()) < 0) {
          logger.warn("upload of our {} ended: the file has become shorter", artifact);
          return;
        }
      }
      int length = part.flip().remaining();
      if (!peer.enqueueFrame(
          Command.UPDATE_V2_ANSWER,
          UpdateV2Codec.part(
              artifact.code(),
              record.getRootProfile(),
              record.getTimestamp(),
              size,
              offset,
              part))) {
        return;
      }
      offset += length;
      pace.progress(nanoClock.getAsLong(), offset);
    }
    logger.info("sent our {} ({}, {} bytes) to {}", artifact, record.getTimestamp(), size, peer);
  }
}
