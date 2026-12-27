package im.redpanda.updater;

import static im.redpanda.updater.UpdateTransfer.reporting;

import im.redpanda.core.Command;
import im.redpanda.core.ServerContext;
import im.redpanda.core.UpdateRecord;
import im.redpanda.crypto.identity.Fingerprint;
import im.redpanda.crypto.policy.UpdateStatement;
import im.redpanda.crypto.policy.UpdateStatement.Artifact;
import im.redpanda.ops.Log;
import im.redpanda.transport.Peer;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.LongSupplier;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * The sending side of {@link UpdateExchangeV24}, which states the rules: the offers and the one
 * upload slot with its queue.
 */
final class UploadsV24 {

  private static final Logger logger = LogManager.getLogger();

  /** The next part is read only when at most this waits on the connection. */
  static final int SEND_BELOW_BYTES = 32 * 1024;

  /** How long the slot is kept for a node that has been told it is its turn. */
  static final Duration TURN = Duration.ofSeconds(10);

  /** Uploads of one version of an artifact over one connection. */
  static final int UPLOADS_PER_CONNECTION = 3;

  /** How often a waiting upload looks at its connection. */
  private static final long WAIT_MILLIS = 5;

  /** Who has the upload slot: it uploads, or the slot waits for its request. */
  private static final class Turn {
    final Peer peer;
    final Artifact artifact;
    final long sinceNanos;
    boolean uploading;

    Turn(Peer peer, Artifact artifact, long sinceNanos) {
      this.peer = peer;
      this.artifact = artifact;
      this.sinceNanos = sinceNanos;
    }
  }

  private static final class Count {
    long timestamp;
    int uploads;
  }

  private final ServerContext serverContext;
  private final UpdateV2Handler updates;
  private final LongSupplier nanoClock;

  /** Guarded by this, as are the two maps. No file is touched and nothing sent while it is held. */
  private Turn turn;

  /** The waiting requests: one place for each node, in the order of the turns. */
  private final LinkedHashMap<Fingerprint, EnumMap<Artifact, Peer>> queue = new LinkedHashMap<>();

  private final Map<Peer, EnumMap<Artifact, Count>> counts = new HashMap<>();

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

  private void offerLater(Artifact artifact, Peer peer) {
    UpdateTransfer.updateTaskPool.execute(
        reporting("update-v24-offer", () -> offer(artifact, peer)));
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

  /** The peer asks for the version of the record, which is the one we offer. */
  void requested(Peer peer, Artifact artifact, UpdateRecord record) {
    Fingerprint node = peer.fingerprintOfNodeV24();
    boolean start = false;
    boolean busy = false;
    synchronized (this) {
      // closed meanwhile: closed(peer) may have passed and would not come again
      if (node == null || !peer.isConnected() || used(peer, artifact, record)) {
        return;
      }
      if (turn == null) {
        turn = new Turn(peer, artifact, nanoClock.getAsLong());
        start = true;
      } else if (turn.peer == peer && turn.artifact == artifact) {
        start = !turn.uploading;
      } else {
        busy =
            queue.computeIfAbsent(node, unused -> new EnumMap<>(Artifact.class)).put(artifact, peer)
                != peer;
      }
      if (start) {
        turn.uploading = true;
        count(peer, artifact, record);
      }
    }
    if (start) {
      UpdateTransfer.updateTaskPool.execute(
          reporting("update-v24-upload", () -> upload(artifact, record, peer)));
    } else if (busy) {
      // a second offer of what it has asked for: it is to keep waiting
      offerLater(artifact, peer);
    }
  }

  private boolean used(Peer peer, Artifact artifact, UpdateRecord record) {
    EnumMap<Artifact, Count> of = counts.get(peer);
    Count count = of == null ? null : of.get(artifact);
    return count != null
        && count.timestamp == record.getTimestamp()
        && count.uploads >= UPLOADS_PER_CONNECTION;
  }

  private void count(Peer peer, Artifact artifact, UpdateRecord record) {
    Count count =
        counts
            .computeIfAbsent(peer, unused -> new EnumMap<>(Artifact.class))
            .computeIfAbsent(artifact, unused -> new Count());
    if (count.timestamp != record.getTimestamp()) {
      count.timestamp = record.getTimestamp();
      count.uploads = 0;
    }
    count.uploads++;
  }

  void closed(Peer peer) {
    synchronized (this) {
      counts.remove(peer);
      queue.values().forEach(places -> places.values().removeIf(waiting -> waiting == peer));
      queue.values().removeIf(Map::isEmpty);
      // a running upload ends by itself and passes the slot on
      if (turn != null && turn.peer == peer && !turn.uploading) {
        pass();
      }
    }
  }

  /** Takes the slot from a node that has not asked in time. */
  synchronized void tick() {
    if (turn != null
        && !turn.uploading
        && nanoClock.getAsLong() - turn.sinceNanos >= TURN.toNanos()) {
      pass();
    }
  }

  /**
   * Hands the slot to the first in the queue, whom the offer tells so. The node that had it goes to
   * the back first. Holds the lock of this.
   */
  private void pass() {
    Fingerprint last = turn.peer.fingerprintOfNodeV24();
    turn = null;
    EnumMap<Artifact, Peer> again = queue.remove(last);
    if (again != null) {
      queue.put(last, again);
    }
    if (queue.isEmpty()) {
      return;
    }
    Fingerprint node = queue.keySet().iterator().next();
    EnumMap<Artifact, Peer> places = queue.remove(node);
    Artifact artifact = places.keySet().iterator().next();
    Peer peer = places.remove(artifact);
    if (!places.isEmpty()) {
      queue.put(node, places);
    }
    turn = new Turn(peer, artifact, nanoClock.getAsLong());
    offerLater(artifact, peer);
  }

  private synchronized boolean othersWait(Fingerprint node) {
    return queue.keySet().stream().anyMatch(waiting -> !waiting.equals(node));
  }

  private void upload(Artifact artifact, UpdateRecord record, Peer peer) {
    Path file = UpdateV2Handler.file(artifact);
    // opened before it is checked, so that a file put in its place is not sent under this record
    try (FileChannel in = FileChannel.open(file, StandardOpenOption.READ)) {
      long size = in.size();
      if (size < 1 || size > UpdateStatement.MAX_FILE_BYTES || !holds(artifact, file, record)) {
        logger.warn("not uploading {}: it is not the file our v2 signature is of", file);
        return;
      }
      sendParts(artifact, record, peer, in, (int) size);
    } catch (IOException e) {
      logger.warn("could not read {} to upload it", file, e);
      Log.sentry(e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    } finally {
      synchronized (this) {
        pass();
      }
    }
  }

  private void sendParts(
      Artifact artifact, UpdateRecord record, Peer peer, FileChannel in, int size)
      throws IOException, InterruptedException {
    Fingerprint node = peer.fingerprintOfNodeV24();
    TransferPace pace = new TransferPace(nanoClock.getAsLong());
    ByteBuffer part = ByteBuffer.allocate(UpdateV2Codec.PART_BYTES);
    int offset = 0;
    while (offset < size) {
      String over = pace.expired(nanoClock.getAsLong(), othersWait(node), true).orElse(null);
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
