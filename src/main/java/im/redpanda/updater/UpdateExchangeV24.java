package im.redpanda.updater;

import static im.redpanda.updater.UpdateTransfer.MAX_FUTURE_SKEW_MS;
import static im.redpanda.updater.UpdateTransfer.reporting;

import im.redpanda.core.Command;
import im.redpanda.core.ServerContext;
import im.redpanda.core.UpdateRecord;
import im.redpanda.crypto.identity.Fingerprint;
import im.redpanda.crypto.policy.UpdateStatement;
import im.redpanda.crypto.policy.UpdateStatement.Artifact;
import im.redpanda.crypto.policy.UpdateVerifier;
import im.redpanda.ops.Log;
import im.redpanda.ops.Settings;
import im.redpanda.transport.Peer;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import java.util.stream.Stream;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * Update format v2 over protocol 24, commands 17–19 between the nodes of one node's links. A {@link
 * Peer} here is the one of a single connection; a node is known by its fingerprint.
 *
 * <p>Offer and request are those of protocol 23. The file of an answer comes in parts ({@link
 * UpdateV2Codec#part}), so that no frame holds it and other commands pass in between.
 *
 * <p><b>Sending.</b> One upload at a time. A request that finds the slot taken waits in a queue,
 * one for each connection and artifact and one place for each node, and is answered at once with
 * the offer of the same version again: keep waiting. At its turn the node gets that offer once
 * more, and the slot is its own for {@link UploadsV24#TURN}; it asks again and the parts follow.
 * Afterwards it goes to the back of the queue. One connection gets a version at most {@link
 * UploadsV24#UPLOADS_PER_CONNECTION} times. The next part is read only when at most {@link
 * UploadsV24#SEND_BELOW_BYTES} wait on the connection.
 *
 * <p><b>Receiving.</b> One download at a time, only for an open request, into a temporary file of
 * its own beside the target; all parts but the last are full ones. It ends with the installation,
 * with a deviation, which closes the connection, with the connection or with a time limit. Offers
 * that come meanwhile are kept, one per connection and artifact, and taken up oldest first. A
 * second offer of the version asked for, before the first part, is answered with the request again
 * and ends {@link TransferPace#STALL} for this download. The parts of a request this node has ended
 * itself are dropped. After a failed write nothing is asked for during {@link #WRITE_PAUSE}.
 *
 * <p><b>Time limits</b>, on both sides: {@link TransferPace#STALL} without a part, {@link
 * TransferPace#TOTAL} in all, and, while another node waits, {@link TransferPace#WINDOW_BYTES} of
 * the file in each {@link TransferPace#WINDOW}. A node whose download ran out of time after a part,
 * or during which the signature or file was wrong, or which left {@link #UNANSWERED_REQUESTS}
 * requests without any answer, gets no download during {@link #REFUSAL}, also over a new
 * connection.
 */
public final class UpdateExchangeV24 {

  private static final Logger logger = LogManager.getLogger();

  static final Duration REFUSAL = Duration.ofHours(1);
  static final Duration WRITE_PAUSE = Duration.ofMinutes(5);
  static final int UNANSWERED_REQUESTS = 3;

  /** The nodes whose failures are remembered; beyond them the one not seen longest is forgotten. */
  private static final int REMEMBERED_NODES = 1024;

  private static final String TEMPORARY_SUFFIX = ".part";

  /** Runs before each write of a part, inside the lock of its file. Tests only. */
  static volatile Consumer<Path> writeHookForTests = file -> {};

  /** A version of an artifact, as a request names it. */
  private record Version(Artifact artifact, int profile, long timestamp) {}

  private record Kept(UpdateRecord offered, long order) {}

  /** What is kept of one connection to a node. */
  private static final class Connection {
    /** Offers not yet taken up because a download ran. */
    final Map<Artifact, Kept> offers = new EnumMap<>(Artifact.class);

    /**
     * Requests this node has ended whose parts may still come; true once one of them has come, and
     * then the version is not asked for again on this connection until the last one has.
     */
    final Map<Version, Boolean> ended = new HashMap<>();
  }

  /** What a node has done, over all its connections. */
  private static final class Failures {
    int unanswered;
    boolean refused;
    long refusedNanos;
  }

  /** The one download of this node, from the check of its offer to the installation. */
  private static final class Download {
    final Artifact artifact;
    final UpdateRecord offered;
    final Peer peer;

    /** Held over every access to the file, never together with the lock of the exchange. */
    final Object io = new Object();

    /** Null until the request goes out, as are {@link #out} and {@link #pace}. */
    Path file;

    FileChannel out;
    TransferPace pace;
    int length;
    int received;

    /** The sender has said that it knows of the request: it is busy, or it is our turn. */
    boolean queued;

    /** Set once all parts are there: no time limit and no part any more. */
    boolean complete;

    Download(Artifact artifact, UpdateRecord offered, Peer peer) {
      this.artifact = artifact;
      this.offered = offered;
      this.peer = peer;
    }

    Version version() {
      return new Version(artifact, offered.getRootProfile(), offered.getTimestamp());
    }
  }

  private final ServerContext serverContext;
  private final UpdateV2Handler updates;
  private final UploadsV24 uploads;
  private final LongSupplier nanoClock;

  /**
   * Guarded by this, as are the fields below. No file is touched, nothing sent and nothing closed
   * while it is held.
   */
  private final Map<Peer, Connection> connections = new HashMap<>();

  private final LinkedHashMap<Fingerprint, Failures> failures =
      new LinkedHashMap<>(16, 0.75f, true) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<Fingerprint, Failures> eldest) {
          return size() > REMEMBERED_NODES;
        }
      };

  private Download download;
  private long offers;
  private boolean paused;
  private long pausedNanos;

  /**
   * Removes what an earlier run of this node has left of a download.
   *
   * @param nanoClock the clock of the time limits
   */
  public UpdateExchangeV24(ServerContext serverContext, LongSupplier nanoClock) {
    this.serverContext = serverContext;
    this.updates = new UpdateV2Handler(serverContext);
    this.uploads = new UploadsV24(serverContext, updates, nanoClock);
    this.nanoClock = nanoClock;
    for (Artifact artifact : Artifact.values()) {
      temporaryFiles(artifact, serverContext.getPort()).forEach(UpdateExchangeV24::delete);
    }
  }

  private static Path target(Artifact artifact) {
    Path target =
        artifact == Artifact.NODE_JAR
            ? UpdateTransfer.updateInstallPath()
            : UpdateTransfer.updateApkPath();
    return target.toAbsolutePath();
  }

  /** The start of the names of this node's temporary files: nodes may share the directory. */
  private static String temporaryPrefix(Artifact artifact, int port) {
    return target(artifact).getFileName() + "." + port + "-";
  }

  static List<Path> temporaryFiles(Artifact artifact, int port) {
    String prefix = temporaryPrefix(artifact, port);
    Path directory = target(artifact).getParent();
    try (Stream<Path> files = Files.list(directory)) {
      return files
          .filter(
              file -> {
                String name = file.getFileName().toString();
                return name.startsWith(prefix) && name.endsWith(TEMPORARY_SUFFIX);
              })
          .toList();
    } catch (IOException e) {
      logger.warn("could not list {}", directory, e);
      return List.of();
    }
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
      execute("update-v24-offer", () -> uploads.offer(artifact, peer));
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
    uploads.closed(peer);
    if (ended != null) {
      logger.info("{} download ended: the connection is closed", ended.artifact);
      takeUpNextOffer();
    }
  }

  /** The time limits. */
  public void tick() {
    uploads.tick();
    expireDownload();
    takeUpNextOffer();
  }

  private void expireDownload() {
    Download ended;
    String reason;
    synchronized (this) {
      ended = download;
      if (ended == null || ended.pace == null || ended.complete) {
        return;
      }
      // queued at the sender, it may wait for the first part; once they come, they must not stop
      boolean stalls = !ended.queued || ended.received > 0;
      reason =
          ended.pace.expired(nanoClock.getAsLong(), othersWait(ended.peer), stalls).orElse(null);
      if (reason == null) {
        return;
      }
      Fingerprint node = ended.peer.fingerprintOfNodeV24();
      if (ended.received > 0) {
        refuseNode(node);
      } else if (!ended.queued && ++failures(node).unanswered >= UNANSWERED_REQUESTS) {
        refuseNode(node);
      }
      rememberEnded(ended, ended.received > 0);
      end(ended);
    }
    logger.info(
        "{} download from {} ended at {} of {} bytes: {}",
        ended.artifact,
        ended.peer,
        ended.received,
        ended.length,
        reason);
  }

  /** Whether another node's offer waits for the download. Holds the lock of this. */
  private boolean othersWait(Peer current) {
    Fingerprint node = current.fingerprintOfNodeV24();
    return connections.entrySet().stream()
        .filter(entry -> !node.equals(entry.getKey().fingerprintOfNodeV24()))
        .filter(entry -> !refused(entry.getKey().fingerprintOfNodeV24()))
        .anyMatch(
            entry ->
                entry.getValue().offers.entrySet().stream()
                    .anyMatch(kept -> mayBeAsked(entry.getValue(), kept)));
  }

  /** Not while parts of an ended request of this version still come. */
  private static boolean mayBeAsked(Connection connection, Map.Entry<Artifact, Kept> kept) {
    UpdateRecord offered = kept.getValue().offered();
    Version version = new Version(kept.getKey(), offered.getRootProfile(), offered.getTimestamp());
    return !Boolean.TRUE.equals(connection.ended.get(version));
  }

  private void rememberEnded(Download ended, boolean partsCame) {
    Connection connection = connections.get(ended.peer);
    if (connection != null) {
      connection.ended.put(ended.version(), partsCame);
    }
  }

  private Failures failures(Fingerprint node) {
    return failures.computeIfAbsent(node, unused -> new Failures());
  }

  private void refuseNode(Fingerprint node) {
    Failures of = failures(node);
    of.refused = true;
    of.refusedNanos = nanoClock.getAsLong();
    of.unanswered = 0;
  }

  private boolean refused(Fingerprint node) {
    Failures of = failures.get(node);
    if (of == null || !of.refused) {
      return false;
    }
    of.refused = nanoClock.getAsLong() - of.refusedNanos < REFUSAL.toNanos();
    return of.refused;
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
    Version version = new Version(artifact, offered.getRootProfile(), offered.getTimestamp());
    boolean askAgain = false;
    synchronized (this) {
      Connection connection = connections.get(peer);
      if (connection == null || refused(peer.fingerprintOfNodeV24())) {
        return true;
      }
      if (download != null && download.peer == peer && download.version().equals(version)) {
        // of what we are asking for: the sender knows of the request and is busy or ready
        askAgain = download.pace != null && download.received == 0;
        download.queued |= askAgain;
      } else {
        Kept before = connection.offers.get(artifact);
        connection.offers.put(
            artifact, new Kept(offered, before == null ? offers++ : before.order()));
      }
    }
    if (askAgain) {
      sendRequest(peer, version);
    }
    takeUpNextOffer();
    return true;
  }

  private static boolean sendRequest(Peer peer, Version version) {
    return peer.enqueueFrame(
        Command.UPDATE_V2_REQUEST,
        UpdateV2Codec.body(
            UpdateV2Codec.request(
                version.artifact().code(), version.profile(), version.timestamp())));
  }

  private boolean wanted(Artifact artifact, UpdateRecord offered) {
    return offered.getRootProfile() == serverContext.getUpdateVerifier().rootProfile()
        && offered.getTimestamp() <= System.currentTimeMillis() + MAX_FUTURE_SKEW_MS
        && offered.getTimestamp() > updates.floor(artifact)
        && (artifact != Artifact.NODE_JAR || Settings.isLoadUpdates());
  }

  /** Takes up the oldest kept offer, if no download runs. Touches no file. */
  private void takeUpNextOffer() {
    Download next;
    synchronized (this) {
      if (paused && nanoClock.getAsLong() - pausedNanos >= WRITE_PAUSE.toNanos()) {
        paused = false;
      }
      if (download != null || paused) {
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

  /** Removes and returns the oldest kept offer; null if there is none. Holds the lock of this. */
  private Download pollOffer() {
    Peer from = null;
    Artifact oldest = null;
    long order = Long.MAX_VALUE;
    for (Map.Entry<Peer, Connection> entry : connections.entrySet()) {
      if (refused(entry.getKey().fingerprintOfNodeV24())) {
        continue;
      }
      Connection connection = entry.getValue();
      for (Map.Entry<Artifact, Kept> kept : connection.offers.entrySet()) {
        if (kept.getValue().order() < order && mayBeAsked(connection, kept)) {
          from = entry.getKey();
          oldest = kept.getKey();
          order = kept.getValue().order();
        }
      }
    }
    if (from == null) {
      return null;
    }
    return new Download(oldest, connections.get(from).offers.remove(oldest).offered(), from);
  }

  /** Verifies the signature of the offer before anything is downloaded, then asks for the file. */
  private void request(Download next) {
    boolean sent = false;
    try {
      UpdateRecord offered = next.offered;
      // it may have been installed while it was kept
      if (!wanted(next.artifact, offered)) {
        return;
      }
      UpdateStatement statement =
          new UpdateStatement(
              next.artifact, offered.getRootProfile(), offered.getTimestamp(), offered.getDigest());
      if (!serverContext.getUpdateVerifier().verify(statement, offered.getSignatureBlock())) {
        logger.warn("update offer {} from {} rejected: signature invalid", statement, next.peer);
        synchronized (this) {
          refuseNode(next.peer.fingerprintOfNodeV24());
        }
        return;
      }
      if (!openTemporary(next)) {
        return;
      }
      sent = sendRequest(next.peer, next.version());
      if (sent) {
        logger.info(
            "our {} is outdated, requested the {} build from {}",
            next.artifact,
            offered.getTimestamp(),
            next.peer);
      }
    } catch (IOException e) {
      logger.warn("could not create a file for the {} download", next.artifact, e);
      Log.sentry(e);
      pauseAfterWriteError();
    } finally {
      if (!sent) {
        finish(next);
      }
    }
  }

  /**
   * A new file of its own for the download: created, so no file or link of that name is followed.
   *
   * @return false if the download has ended meanwhile
   */
  private boolean openTemporary(Download next) throws IOException {
    Path file =
        Files.createTempFile(
            target(next.artifact).getParent(),
            temporaryPrefix(next.artifact, serverContext.getPort()),
            TEMPORARY_SUFFIX);
    FileChannel out;
    try {
      out = FileChannel.open(file, StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS);
    } catch (IOException e) {
      delete(file);
      throw e;
    }
    synchronized (this) {
      if (download == next) {
        next.file = file;
        next.out = out;
        next.pace = new TransferPace(nanoClock.getAsLong());
        // asked anew: what comes now answers this request
        Connection connection = connections.get(next.peer);
        if (connection != null) {
          connection.ended.remove(next.version());
        }
        return true;
      }
    }
    out.close();
    delete(file);
    return false;
  }

  private synchronized void pauseAfterWriteError() {
    paused = true;
    pausedNanos = nanoClock.getAsLong();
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
    String deviation = null;
    Download current;
    synchronized (this) {
      current = download;
      if (part == null) {
        deviation = "malformed update part";
      } else if (current == null || current.peer != peer || !awaits(current, part)) {
        if (drop(peer, part)) {
          return true;
        }
        deviation = "unrequested update";
      } else if (part.offset() != current.received
          || (current.received > 0 && part.fileLength() != current.length)
          || part.data().length
              != Math.min(UpdateV2Codec.PART_BYTES, part.fileLength() - part.offset())) {
        deviation = "update parts out of order or length";
      } else {
        current.length = part.fileLength();
      }
    }
    if (deviation != null) {
      refuse(peer, deviation);
      return true;
    }
    try {
      write(current, part.data());
    } catch (IOException | UncheckedIOException e) {
      logger.warn("could not write {}, download ended", current.file, e);
      Log.sentry(e);
      writeFailed(current, part);
      return true;
    }
    synchronized (this) {
      if (download != current) {
        return true;
      }
      current.received += part.data().length;
      current.pace.progress(nanoClock.getAsLong(), current.received);
      failures(peer.fingerprintOfNodeV24()).unanswered = 0;
      current.complete = current.received == current.length;
      // asked more than once: the parts may come a second time
      if (current.complete && current.queued) {
        rememberEnded(current, false);
      }
    }
    if (current.complete) {
      Download finished = current;
      execute("update-v24-install", () -> install(finished));
    }
    return true;
  }

  private static void write(Download current, byte[] part) throws IOException {
    synchronized (current.io) {
      // a download that has ended meanwhile has its file closed, or is about to
      if (current.out.isOpen()) {
        writeHookForTests.accept(current.file);
        ByteBuffer data = ByteBuffer.wrap(part);
        while (data.hasRemaining()) {
          current.out.write(data);
        }
      }
    }
  }

  private void writeFailed(Download current, UpdateV2Codec.Part part) {
    pauseAfterWriteError();
    synchronized (this) {
      if (download == current && part.offset() + part.data().length < part.fileLength()) {
        rememberEnded(current, true);
      }
    }
    finish(current);
  }

  /** Whether the part belongs to a request this node has ended. Holds the lock of this. */
  private boolean drop(Peer peer, UpdateV2Codec.Part part) {
    Connection connection = connections.get(peer);
    Artifact artifact = Artifact.of(part.artifact()).orElse(null);
    if (connection == null || artifact == null) {
      return false;
    }
    Version version = new Version(artifact, part.profile(), part.timestamp());
    if (!connection.ended.containsKey(version)) {
      return false;
    }
    if (part.offset() + part.data().length >= part.fileLength()) {
      connection.ended.remove(version);
    } else {
      connection.ended.put(version, true);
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
      byte[] data;
      synchronized (complete.io) {
        complete.out.close();
        // another process may have written to it: no more is read than was received
        data =
            Files.size(complete.file) == complete.length ? Files.readAllBytes(complete.file) : null;
      }
      if (data == null) {
        logger.warn("{} is not what was received, not installed", complete.file);
      } else if (Arrays.equals(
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
      peers.forEach(peer -> uploads.offer(Artifact.APK, peer));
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

  /**
   * Frees the download; its file is closed and deleted by a task of its own. Holds the lock of
   * this.
   */
  private void end(Download ended) {
    download = null;
    if (ended.out != null) {
      execute(
          "update-v24-discard",
          () -> {
            synchronized (ended.io) {
              try {
                ended.out.close();
              } catch (IOException e) {
                logger.warn("could not close {}", ended.file, e);
              }
              delete(ended.file);
            }
          });
    }
  }

  private static void delete(Path file) {
    try {
      Files.deleteIfExists(file);
    } catch (IOException e) {
      logger.warn("could not delete {}", file, e);
    }
  }

  /** A deviation from the exchange closes the connection. */
  private void refuse(Peer peer, String reason) {
    logger.warn("disconnecting {}: {}", peer, reason);
    synchronized (this) {
      if (download != null && download.peer == peer) {
        refuseNode(peer.fingerprintOfNodeV24());
      }
    }
    peer.disconnect(reason);
  }

  // ---------------------------------------------------------------------------------------------
  // 18: they ask for what we offered
  // ---------------------------------------------------------------------------------------------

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
    uploads.requested(peer, artifact, record);
    return true;
  }

  private static void execute(String name, Runnable task) {
    UpdateTransfer.updateTaskPool.execute(reporting(name, task));
  }
}
