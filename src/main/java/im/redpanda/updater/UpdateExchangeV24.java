package im.redpanda.updater;

import static im.redpanda.updater.UpdateTransfer.MAX_FUTURE_SKEW_MS;
import static im.redpanda.updater.UpdateTransfer.reporting;

import im.redpanda.core.Command;
import im.redpanda.core.ServerContext;
import im.redpanda.core.UpdateRecord;
import im.redpanda.crypto.policy.UpdateStatement;
import im.redpanda.crypto.policy.UpdateStatement.Artifact;
import im.redpanda.crypto.policy.UpdateVerifier;
import im.redpanda.ops.Log;
import im.redpanda.ops.Settings;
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
import java.util.EnumMap;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.LongSupplier;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * Update format v2 over protocol 24, commands 17–19 between the nodes of one node's links. A {@link
 * Peer} here is the one of a single connection: what is asked for belongs to it and ends with it.
 *
 * <p>Offer and request are those of protocol 23. The file of an answer comes in parts ({@link
 * UpdateV2Codec#part}), so that no frame holds it and other commands pass in between.
 *
 * <p><b>Receiving.</b> One download at a time on this node, only for an open request, the parts
 * without a gap from 0, into a temporary file beside the target. It ends with the installation,
 * with a deviation, which closes the connection, with the connection, after {@link #STALL} without
 * a part or after {@link #TOTAL}; each end deletes the file. Offers that come meanwhile are kept,
 * one per connection and artifact, and taken up afterwards.
 *
 * <p><b>Sending.</b> One upload at a time. A part is read from the file only when less than {@link
 * #SEND_BELOW_BYTES} wait on the connection; the upload gives up after {@link #STALL} without a
 * part queued or after {@link #TOTAL}. A request that finds the upload busy is not queued: its
 * sender gets a new offer once the upload is over.
 */
public final class UpdateExchangeV24 {

  private static final Logger logger = LogManager.getLogger();

  static final int SEND_BELOW_BYTES = 128 * 1024;
  static final Duration STALL = Duration.ofSeconds(30);
  static final Duration TOTAL = Duration.ofMinutes(15);

  /** After this many requests without a single part, a connection gets no further download. */
  static final int UNANSWERED_REQUESTS = 3;

  /** How often a waiting upload looks at its connection. */
  private static final long WAIT_MILLIS = 5;

  /** What is kept of one connection to a node. */
  private static final class Connection {
    /** Set once it has delivered something wrong or too slowly: it gets no further download. */
    boolean refused;

    int unanswered;

    /** Offers not yet taken up because a download ran. */
    final Map<Artifact, UpdateRecord> offers = new EnumMap<>(Artifact.class);
  }

  /** The one download of this node, from the check of its offer to the installation. */
  private static final class Download {
    final Artifact artifact;
    final UpdateRecord offered;
    final Peer peer;
    final Path file;

    /** Null until the request goes out. */
    FileChannel out;

    int length;
    int received;
    long startedNanos;
    long partNanos;

    /** Set once all parts are there: no time limit and no part any more. */
    boolean complete;

    Download(Artifact artifact, UpdateRecord offered, Peer peer) {
      this.artifact = artifact;
      this.offered = offered;
      this.peer = peer;
      this.file = temporaryFile(artifact);
    }
  }

  private record Waiting(Peer peer, Artifact artifact) {}

  private final ServerContext serverContext;
  private final UpdateV2Handler updates;
  private final LongSupplier nanoClock;

  /** Guarded by this, as is {@link #download}. Nothing is sent or closed while it is held. */
  private final Map<Peer, Connection> connections = new HashMap<>();

  private Download download;

  private final Object uploadLock = new Object();

  /** Whom the running upload goes to, null without one; guarded by {@link #uploadLock}. */
  private Peer uploadingTo;

  private final Set<Waiting> waiting = new LinkedHashSet<>();

  /**
   * Removes what an earlier run has left of a download.
   *
   * @param nanoClock the clock of the time limits
   */
  public UpdateExchangeV24(ServerContext serverContext, LongSupplier nanoClock) {
    this.serverContext = serverContext;
    this.updates = new UpdateV2Handler(serverContext);
    this.nanoClock = nanoClock;
    for (Artifact artifact : Artifact.values()) {
      delete(temporaryFile(artifact));
    }
  }

  static Path temporaryFile(Artifact artifact) {
    Path target =
        artifact == Artifact.NODE_JAR
            ? UpdateTransfer.updateInstallPath()
            : UpdateTransfer.updateApkPath();
    return target.resolveSibling(target.getFileName() + ".part");
  }

  // ---------------------------------------------------------------------------------------------
  // the connections

  /** A connection to a node is finished: offers it what we hold a signature of. */
  public void attached(Peer peer) {
    if (serverContext.getUpdateVerifier() == null || peer.isLightClient()) {
      return;
    }
    synchronized (this) {
      // closed meanwhile: closed(peer) may have passed and would not come again
      if (!peer.isConnected()) {
        return;
      }
      connections.computeIfAbsent(peer, unused -> new Connection());
    }
    for (Artifact artifact : Artifact.values()) {
      execute("update-v24-offer", () -> sendOffer(artifact, peer));
    }
  }

  public void closed(Peer peer) {
    Download ended = null;
    synchronized (this) {
      connections.remove(peer);
      if (download != null && download.peer == peer && !download.complete) {
        ended = download;
        end(ended);
      }
    }
    synchronized (uploadLock) {
      waiting.removeIf(entry -> entry.peer() == peer);
    }
    if (ended != null) {
      logger.info("{} download ended: the connection is closed", ended.artifact);
      takeUpNextOffer();
    }
  }

  /** The time limits of the download. */
  public void tick() {
    Download ended;
    synchronized (this) {
      ended = download;
      if (ended == null || ended.out == null || ended.complete) {
        return;
      }
      long now = nanoClock.getAsLong();
      if (now - ended.partNanos < STALL.toNanos() && now - ended.startedNanos < TOTAL.toNanos()) {
        return;
      }
      Connection connection = connections.get(ended.peer);
      if (connection != null) {
        connection.unanswered++;
        connection.refused |= ended.received > 0 || connection.unanswered >= UNANSWERED_REQUESTS;
      }
      end(ended);
    }
    logger.info(
        "{} download from {} ended: too slow, {} of {} bytes",
        ended.artifact,
        ended.peer,
        ended.received,
        ended.length);
    takeUpNextOffer();
  }

  // ---------------------------------------------------------------------------------------------
  // 17: they offer

  /**
   * @return false if this node takes no updates
   */
  public boolean offered(Peer peer, byte[] body) {
    UpdateVerifier verifier = serverContext.getUpdateVerifier();
    if (verifier == null) {
      return false;
    }
    if (!(UpdateV2Codec.readOffer(ByteBuffer.wrap(body)) instanceof UpdateV2Codec.Offer offer)
        || body.length != offer.consumed() - 1) {
      refuse(peer, "malformed update offer");
      return true;
    }
    Artifact artifact = Artifact.of(offer.artifact()).orElse(null);
    if (artifact == null) {
      return true;
    }
    UpdateRecord offered =
        new UpdateRecord(
            offer.profile(),
            offer.timestamp(),
            offer.digest(),
            Arrays.copyOfRange(body, UpdateV2Codec.OFFER_HEAD_BYTES, body.length));
    if (!wanted(artifact, offered)) {
      return true;
    }
    synchronized (this) {
      Connection connection = connections.get(peer);
      if (connection == null || connection.refused) {
        return true;
      }
      connection.offers.put(artifact, offered);
    }
    takeUpNextOffer();
    return true;
  }

  private boolean wanted(Artifact artifact, UpdateRecord offered) {
    return offered.getRootProfile() == serverContext.getUpdateVerifier().rootProfile()
        && offered.getTimestamp() <= System.currentTimeMillis() + MAX_FUTURE_SKEW_MS
        && offered.getTimestamp() > updates.floor(artifact)
        && (artifact != Artifact.NODE_JAR || Settings.isLoadUpdates());
  }

  /** Takes up one kept offer, if no download runs. */
  private void takeUpNextOffer() {
    Download next;
    synchronized (this) {
      if (download != null) {
        return;
      }
      next = pollOffer();
      if (next == null) {
        return;
      }
      download = next;
    }
    execute("update-v24-request", () -> request(next));
  }

  /** Removes and returns one kept offer; null if there is none. Holds the lock of this. */
  private Download pollOffer() {
    for (Map.Entry<Peer, Connection> entry : connections.entrySet()) {
      Connection connection = entry.getValue();
      for (Artifact artifact : Artifact.values()) {
        if (connection.refused) {
          break;
        }
        UpdateRecord offered = connection.offers.remove(artifact);
        if (offered != null && wanted(artifact, offered)) {
          return new Download(artifact, offered, entry.getKey());
        }
      }
    }
    return null;
  }

  /** Verifies the signature of the offer before anything is downloaded, then asks for the file. */
  private void request(Download next) {
    boolean sent = false;
    try {
      UpdateRecord offered = next.offered;
      UpdateStatement statement =
          new UpdateStatement(
              next.artifact, offered.getRootProfile(), offered.getTimestamp(), offered.getDigest());
      if (!serverContext.getUpdateVerifier().verify(statement, offered.getSignatureBlock())) {
        logger.warn("update offer {} from {} rejected: signature invalid", statement, next.peer);
        refuseDownloads(next.peer);
        return;
      }
      synchronized (this) {
        if (download != next) {
          return;
        }
        next.out =
            FileChannel.open(
                next.file,
                StandardOpenOption.CREATE,
                StandardOpenOption.TRUNCATE_EXISTING,
                StandardOpenOption.WRITE);
        next.startedNanos = nanoClock.getAsLong();
        next.partNanos = next.startedNanos;
      }
      sent =
          next.peer.enqueueFrame(
              Command.UPDATE_V2_REQUEST,
              UpdateV2Codec.body(
                  UpdateV2Codec.request(
                      next.artifact.code(), offered.getRootProfile(), offered.getTimestamp())));
      if (sent) {
        logger.info(
            "our {} is outdated, requested the {} build from {}",
            next.artifact,
            offered.getTimestamp(),
            next.peer);
      }
    } catch (IOException e) {
      logger.warn("could not create {} for a download", next.file, e);
      Log.sentry(e);
    } finally {
      if (!sent) {
        finish(next);
      }
    }
  }

  // ---------------------------------------------------------------------------------------------
  // 19: they deliver what we asked for

  /**
   * @return false if this node takes no updates
   */
  public boolean received(Peer peer, byte[] body) {
    if (serverContext.getUpdateVerifier() == null) {
      return false;
    }
    UpdateV2Codec.Part part = UpdateV2Codec.readPart(body).orElse(null);
    String deviation;
    Download complete = null;
    Download failed = null;
    synchronized (this) {
      Download current = download;
      if (part == null) {
        deviation = "malformed update part";
      } else if (current == null || current.peer != peer || !awaits(current, part)) {
        deviation = "unrequested update";
      } else if (part.offset() != current.received
          || (current.received > 0 && part.fileLength() != current.length)
          || part.data().length > part.fileLength() - part.offset()) {
        deviation = "update parts out of order or length";
      } else {
        deviation = null;
        current.length = part.fileLength();
        try {
          ByteBuffer data = ByteBuffer.wrap(part.data());
          while (data.hasRemaining()) {
            current.out.write(data);
          }
          current.received += part.data().length;
          current.partNanos = nanoClock.getAsLong();
          if (current.received == current.length) {
            current.complete = true;
            complete = current;
          }
        } catch (IOException e) {
          logger.warn("could not write {}, download ended", current.file, e);
          Log.sentry(e);
          failed = current;
        }
      }
    }
    if (deviation != null) {
      refuse(peer, deviation);
    } else if (complete != null) {
      Download finished = complete;
      execute("update-v24-install", () -> install(finished));
    } else if (failed != null) {
      finish(failed);
    }
    return true;
  }

  private static boolean awaits(Download current, UpdateV2Codec.Part part) {
    return current.out != null
        && !current.complete
        && part.artifact() == current.artifact.code()
        && part.profile() == current.offered.getRootProfile()
        && part.timestamp() == current.offered.getTimestamp();
  }

  /** Checks the digest of the whole file and installs it as protocol 23 does. */
  private void install(Download complete) {
    boolean installed = false;
    try {
      complete.out.close();
      byte[] data = Files.readAllBytes(complete.file);
      if (Arrays.equals(
          serverContext.getUpdateVerifier().digest(data), complete.offered.getDigest())) {
        delete(complete.file);
        updates.install(complete.artifact, complete.offered, data);
        UpdateRecord stored = updates.record(complete.artifact);
        installed = stored != null && stored.getTimestamp() == complete.offered.getTimestamp();
      } else {
        logger.warn(
            "{} update from {} rejected: not the signed file", complete.artifact, complete.peer);
        refuse(complete.peer, "update that is not the signed file");
      }
    } catch (IOException e) {
      logger.warn("could not read {} to install it", complete.file, e);
      Log.sentry(e);
    } finally {
      finish(complete);
    }
    // a new jar restarts the node, whose connections then offer it
    if (installed && complete.artifact == Artifact.APK) {
      List<Peer> peers;
      synchronized (this) {
        peers = new ArrayList<>(connections.keySet());
      }
      peers.forEach(peer -> sendOffer(Artifact.APK, peer));
    }
  }

  private void finish(Download ended) {
    synchronized (this) {
      if (download != ended) {
        return;
      }
      end(ended);
    }
    takeUpNextOffer();
  }

  /** Deletes the file and frees the download. Holds the lock of this. */
  private void end(Download ended) {
    if (ended.out != null) {
      try {
        ended.out.close();
      } catch (IOException e) {
        logger.warn("could not close {}", ended.file, e);
      }
    }
    delete(ended.file);
    download = null;
  }

  private static void delete(Path file) {
    try {
      Files.deleteIfExists(file);
    } catch (IOException e) {
      logger.warn("could not delete {}", file, e);
    }
  }

  private synchronized void refuseDownloads(Peer peer) {
    Connection connection = connections.get(peer);
    if (connection != null) {
      connection.refused = true;
    }
  }

  /** A deviation from the exchange closes the connection. */
  private void refuse(Peer peer, String reason) {
    logger.warn("disconnecting {}: {}", peer, reason);
    peer.disconnect(reason);
  }

  // ---------------------------------------------------------------------------------------------
  // offering and uploading

  private void sendOffer(Artifact artifact, Peer peer) {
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

  // ---------------------------------------------------------------------------------------------
  // 18: they ask for what we offered

  /**
   * @return false if this node takes no updates
   */
  public boolean requested(Peer peer, byte[] body) {
    if (serverContext.getUpdateVerifier() == null) {
      return false;
    }
    if (body.length != UpdateV2Codec.REQUEST_BYTES
        || !(UpdateV2Codec.readRequest(ByteBuffer.wrap(body))
            instanceof UpdateV2Codec.Request request)) {
      refuse(peer, "malformed update request");
      return true;
    }
    Artifact artifact = Artifact.of(request.artifact()).orElse(null);
    UpdateRecord record = artifact == null ? null : updates.record(artifact);
    if (record == null
        || record.getRootProfile() != request.profile()
        || record.getTimestamp() != request.timestamp()) {
      return true;
    }
    synchronized (uploadLock) {
      if (uploadingTo != null) {
        if (uploadingTo != peer) {
          waiting.add(new Waiting(peer, artifact));
        }
        return true;
      }
      uploadingTo = peer;
    }
    execute("update-v24-upload", () -> upload(artifact, record, peer));
    return true;
  }

  private void upload(Artifact artifact, UpdateRecord record, Peer peer) {
    Path file = UpdateV2Handler.file(artifact);
    try {
      if (!holds(artifact, file, record)) {
        logger.warn("not uploading {}: it is not the file our v2 signature is of", file);
        return;
      }
      sendParts(artifact, record, peer, file);
    } catch (IOException e) {
      logger.warn("could not read {} to upload it", file, e);
      Log.sentry(e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    } finally {
      List<Waiting> next;
      synchronized (uploadLock) {
        uploadingTo = null;
        next = new ArrayList<>(waiting);
        waiting.clear();
      }
      next.forEach(entry -> sendOffer(entry.artifact(), entry.peer()));
    }
  }

  private void sendParts(Artifact artifact, UpdateRecord record, Peer peer, Path file)
      throws IOException, InterruptedException {
    try (FileChannel in = FileChannel.open(file, StandardOpenOption.READ)) {
      long size = in.size();
      if (size < 1 || size > UpdateStatement.MAX_FILE_BYTES) {
        return;
      }
      long started = nanoClock.getAsLong();
      long progress = started;
      ByteBuffer part = ByteBuffer.allocate(UpdateV2Codec.PART_BYTES);
      int offset = 0;
      while (offset < size) {
        long now = nanoClock.getAsLong();
        if (!peer.isConnected()
            || now - progress >= STALL.toNanos()
            || now - started >= TOTAL.toNanos()) {
          logger.info("upload of our {} to {} given up at {} bytes", artifact, peer, offset);
          return;
        }
        if (peer.backlogBytesV24() >= SEND_BELOW_BYTES) {
          Thread.sleep(WAIT_MILLIS);
          continue;
        }
        part.clear().limit((int) Math.min(part.capacity(), size - offset));
        while (part.hasRemaining()) {
          if (in.read(part, (long) offset + part.position()) < 0) {
            logger.warn("upload of our {} ended: {} has become shorter", artifact, file);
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
                (int) size,
                offset,
                part))) {
          return;
        }
        offset += length;
        progress = nanoClock.getAsLong();
      }
      logger.info("sent our {} ({}, {} bytes) to {}", artifact, record.getTimestamp(), size, peer);
    }
  }

  private static void execute(String name, Runnable task) {
    UpdateTransfer.updateTaskPool.execute(reporting(name, task));
  }
}
