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
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import java.util.regex.Pattern;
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
 * <p><b>Sending.</b> Up to {@link UploadsV24#MAX_UPLOADS} uploads at a time, one for each node and
 * source (IPv4 address or IPv6 /64). If all slots are taken, a request displaces the oldest upload
 * that has run longer than {@link UploadsV24#DISPLACEABLE_AFTER}, at most one in that time. A
 * request without a slot is skipped; the protocol has no answer for that. The next part is read
 * only when at most {@link UploadsV24#SEND_BELOW_BYTES} wait on the connection. An upload ends
 * after {@link TransferPace#STALL} without progress or {@link TransferPace#TOTAL} in all.
 *
 * <p><b>Receiving.</b> One download at a time, only for an open request, into a new temporary file
 * beside the target; the parts follow each other from offset 0, all full but the last. An offer is
 * kept, one per connection and artifact, until a newer one replaces it, it is installed or the
 * connection is closed. If no first part comes within {@link #NO_ANSWER}, the sender is busy: the
 * offer asked for least recently comes next, and one node is asked at most once in {@link
 * #ASK_AGAIN}. From the first part on the download ends after {@link TransferPace#STALL} without a
 * part, after {@link TransferPace#TOTAL} in all, and, while the offer of another connection waits,
 * if less than {@link TransferPace#WINDOW_BYTES} come in a {@link TransferPace#WINDOW}. That is no
 * fault of the sender: it is paused for 1, 2, 4 … at most {@link #LONGEST_PAUSE_MINUTES} minutes.
 * Only a wrong signature, a wrong file or a broken rule closes the connection and blocks the node
 * for {@link #REFUSAL}, also over a new connection. The parts of a request this node has ended
 * itself are dropped; a part at offset 0 that answers the open request starts the file anew. After
 * the own file could not be written or installed, nothing is asked for during {@link #WRITE_PAUSE},
 * twice as long after each further failure, at most {@link #LONGEST_WRITE_PAUSE}. An installation
 * starts the pauses over, those of its sender too.
 */
public final class UpdateExchangeV24 {

  private static final Logger logger = LogManager.getLogger();

  static final Duration REFUSAL = Duration.ofHours(1);
  static final Duration WRITE_PAUSE = Duration.ofMinutes(5);
  static final Duration LONGEST_WRITE_PAUSE = WRITE_PAUSE.multipliedBy(32);
  static final Duration NO_ANSWER = Duration.ofSeconds(15);
  static final Duration ASK_AGAIN = Duration.ofSeconds(60);
  static final int LONGEST_PAUSE_MINUTES = 30;

  /** The nodes that are remembered; beyond them the one not seen longest is forgotten. */
  static final int REMEMBERED_NODES = 1024;

  private static final String TEMPORARY_SUFFIX = ".part";

  /** A temporary file of this age is what a run that was broken off has left. */
  private static final Duration LEFTOVER_AGE = Duration.ofHours(24);

  /** Runs before each write of a part, inside the lock of its file. Tests only. */
  static volatile Consumer<Path> writeHookForTests = file -> {};

  /** A version of an artifact, as a request names it. */
  private record Version(Artifact artifact, int profile, long timestamp) {}

  /** The offer of one artifact over one connection. */
  private static final class Offer {
    UpdateRecord offered;

    /** Set when the offer comes and each time it is asked for: the lowest is asked next. */
    long turn;

    Offer(UpdateRecord offered, long turn) {
      this.offered = offered;
      this.turn = turn;
    }
  }

  /** What is kept of one connection to a node. */
  private static final class Connection {
    final Map<Artifact, Offer> offers = new EnumMap<>(Artifact.class);

    /** Requests this node has ended, whose parts may still come. */
    final Set<Version> ended = new HashSet<>();
  }

  /** What is kept of a node, over all its connections. */
  private static final class Sender {
    boolean asked;
    long askedNanos;
    long blockedNanos;
    long blockNanos;
    int pauses;

    void block(long now, Duration time) {
      blockedNanos = now;
      blockNanos = time.toNanos();
    }

    boolean blocked(long now) {
      return now - blockedNanos < blockNanos;
    }
  }

  /** The one download of this node, from the check of its offer to the installation. */
  private static final class Download {
    final Artifact artifact;
    final UpdateRecord offered;
    final Peer peer;

    /** Held over every access to the file, never together with the lock of the exchange. */
    final ReentrantLock io = new ReentrantLock();

    /** Null until the request goes out, as is {@link #out}. */
    Path file;

    FileChannel out;
    long askedNanos;

    /** Null until the first part is there: a busy sender has no limit but {@link #NO_ANSWER}. */
    TransferPace pace;

    int length;
    int received;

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

  private final LinkedHashMap<Fingerprint, Sender> senders =
      new LinkedHashMap<>(16, 0.75f, true) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<Fingerprint, Sender> eldest) {
          return size() > REMEMBERED_NODES;
        }
      };

  private Download download;
  private long turns;
  private boolean paused;
  private long pausedNanos;
  private long pauseNanos;

  /** The failures of the own disk or installation since the last installation. */
  private int writeFailures;

  /**
   * Removes what broken off runs have left of downloads long ago.
   *
   * @param nanoClock the clock of the time limits
   */
  public UpdateExchangeV24(ServerContext serverContext, LongSupplier nanoClock) {
    this.serverContext = serverContext;
    this.updates = new UpdateV2Handler(serverContext);
    this.uploads = new UploadsV24(serverContext, updates, nanoClock);
    this.nanoClock = nanoClock;
    long oldest = System.currentTimeMillis() - LEFTOVER_AGE.toMillis();
    for (Artifact artifact : Artifact.values()) {
      temporaryFiles(artifact).stream()
          .filter(file -> file.toFile().lastModified() < oldest)
          .forEach(UpdateExchangeV24::delete);
    }
  }

  private static Path target(Artifact artifact) {
    Path target =
        artifact == Artifact.NODE_JAR
            ? UpdateTransfer.updateInstallPath()
            : UpdateTransfer.updateApkPath();
    return target.toAbsolutePath();
  }

  /** The files named like the temporary ones of downloads of the artifact. */
  static List<Path> temporaryFiles(Artifact artifact) {
    Path target = target(artifact);
    Pattern name =
        Pattern.compile(
            Pattern.quote(target.getFileName() + ".") + "\\d+" + Pattern.quote(TEMPORARY_SUFFIX));
    try (Stream<Path> files = Files.list(target.getParent())) {
      return files.filter(file -> name.matcher(file.getFileName().toString()).matches()).toList();
    } catch (IOException e) {
      logger.warn("could not list {}", target.getParent(), e);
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
    if (ended != null) {
      logger.info("{} download ended: the connection is closed", ended.artifact);
      takeUpNextOffer();
    }
  }

  /** The time limits. */
  public void tick() {
    expireDownload();
    takeUpNextOffer();
  }

  private void expireDownload() {
    Download ended;
    String reason;
    synchronized (this) {
      ended = download;
      if (ended == null || ended.file == null || ended.complete) {
        return;
      }
      long now = nanoClock.getAsLong();
      if (ended.pace == null) {
        reason = now - ended.askedNanos < NO_ANSWER.toNanos() ? null : "no answer, it is busy";
      } else {
        reason = ended.pace.expired(now, othersWait(ended.peer, now)).orElse(null);
        if (reason != null) {
          Sender sender = sender(ended.peer);
          sender.block(
              now,
              Duration.ofMinutes(
                  Math.min(LONGEST_PAUSE_MINUTES, 1 << Math.min(sender.pauses++, 5))));
        }
      }
      if (reason == null) {
        return;
      }
      Connection connection = connections.get(ended.peer);
      if (connection != null) {
        connection.ended.add(ended.version());
      }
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

  /** Whether an offer of another connection waits for the download. Holds the lock of this. */
  private boolean othersWait(Peer current, long now) {
    forgetRecorded();
    return connections.entrySet().stream()
        .anyMatch(
            entry ->
                entry.getKey() != current
                    && !entry.getValue().offers.isEmpty()
                    && !sender(entry.getKey()).blocked(now));
  }

  /** Holds the lock of this. */
  private Sender sender(Peer peer) {
    return senders.computeIfAbsent(peer.fingerprintOfNodeV24(), unused -> new Sender());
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
      if (connection == null) {
        return true;
      }
      Offer kept = connection.offers.get(artifact);
      if (kept == null) {
        connection.offers.put(artifact, new Offer(offered, ++turns));
      } else if (offered.getTimestamp() > kept.offered.getTimestamp()) {
        kept.offered = offered;
      }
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

  /** Asks for the next offer, if no download runs. Touches no file. */
  private void takeUpNextOffer() {
    Download next;
    synchronized (this) {
      long now = nanoClock.getAsLong();
      if (paused && now - pausedNanos >= pauseNanos) {
        paused = false;
      }
      if (download != null || paused) {
        return;
      }
      next = pollOffer(now);
      if (next == null) {
        return;
      }
      download = next;
    }
    execute("update-v24-request", () -> request(next));
  }

  /**
   * The offer asked for least recently, of the nodes that may be asked; null if there is none. It
   * stays kept. Holds the lock of this.
   */
  private Download pollOffer(long now) {
    forgetRecorded();
    Peer from = null;
    Artifact artifact = null;
    Offer next = null;
    for (Map.Entry<Peer, Connection> entry : connections.entrySet()) {
      Sender sender = sender(entry.getKey());
      if (sender.blocked(now) || sender.asked && now - sender.askedNanos < ASK_AGAIN.toNanos()) {
        continue;
      }
      for (Map.Entry<Artifact, Offer> kept : entry.getValue().offers.entrySet()) {
        if (next == null || kept.getValue().turn < next.turn) {
          from = entry.getKey();
          artifact = kept.getKey();
          next = kept.getValue();
        }
      }
    }
    if (next == null) {
      return null;
    }
    next.turn = ++turns;
    Sender sender = sender(from);
    sender.asked = true;
    sender.askedNanos = now;
    return new Download(artifact, next.offered, from);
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
        refuse(next.peer, "update offer with an invalid signature");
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
            target(next.artifact).getFileName() + ".",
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
        next.askedNanos = nanoClock.getAsLong();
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
    pauseNanos = WRITE_PAUSE.toNanos() << writeFailures;
    if (pauseNanos < LONGEST_WRITE_PAUSE.toNanos()) {
      writeFailures++;
    }
  }

  private synchronized void startPausesOver(Peer sender) {
    writeFailures = 0;
    sender(sender).pauses = 0;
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
    if (part == null) {
      refuse(peer, "malformed update part");
      return true;
    }
    String deviation = null;
    Download current;
    synchronized (this) {
      // closed(peer) has passed since the link looked at its state: no fault of the sender
      if (!connections.containsKey(peer)) {
        return true;
      }
      current = download;
      boolean open = current != null && current.peer == peer && awaits(current, part);
      boolean follows =
          open
              && (part.offset() == 0
                  || current.received > 0
                      && part.offset() == current.received
                      && part.fileLength() == current.length);
      if (!follows) {
        // the rest of a request we have ended
        if (ofEndedRequest(peer, part)) {
          return true;
        }
        deviation = "unrequested update or parts out of order";
      } else if (part.data().length
          != Math.min(UpdateV2Codec.PART_BYTES, part.fileLength() - part.offset())) {
        deviation = "update part of a wrong length";
      } else {
        current.length = part.fileLength();
      }
    }
    if (deviation != null) {
      refuse(peer, deviation);
      return true;
    }
    try {
      write(current, part);
    } catch (IOException | UncheckedIOException e) {
      logger.warn("could not write {}, download ended", current.file, e);
      Log.sentry(e);
      writeFailed(current);
      return true;
    }
    synchronized (this) {
      if (download != current) {
        return true;
      }
      long now = nanoClock.getAsLong();
      if (current.pace == null) {
        current.pace = new TransferPace(now);
      }
      current.received = part.offset() + part.data().length;
      current.pace.progress(now, current.received);
      current.complete = current.received == current.length;
    }
    if (current.complete) {
      Download finished = current;
      execute("update-v24-install", () -> install(finished));
    }
    return true;
  }

  private static void write(Download current, UpdateV2Codec.Part part) throws IOException {
    current.io.lock();
    try {
      // a download that has ended meanwhile has its file closed, or is about to
      if (current.out.isOpen()) {
        if (part.offset() == 0) {
          current.out.truncate(0);
        }
        writeHookForTests.accept(current.file);
        ByteBuffer data = ByteBuffer.wrap(part.data());
        while (data.hasRemaining()) {
          current.out.write(data);
        }
      }
    } finally {
      current.io.unlock();
    }
  }

  private void writeFailed(Download current) {
    pauseAfterWriteError();
    synchronized (this) {
      Connection connection = connections.get(current.peer);
      if (download == current && connection != null) {
        connection.ended.add(current.version());
      }
    }
    finish(current);
  }

  /** Holds the lock of this. */
  private boolean ofEndedRequest(Peer peer, UpdateV2Codec.Part part) {
    Connection connection = connections.get(peer);
    Artifact artifact = Artifact.of(part.artifact()).orElse(null);
    return connection != null
        && artifact != null
        && connection.ended.contains(new Version(artifact, part.profile(), part.timestamp()));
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
    boolean failed = true;
    try {
      byte[] data;
      complete.io.lock();
      try {
        complete.out.close();
        // another process may have written to it: no more is read than was received
        data =
            Files.size(complete.file) == complete.length ? Files.readAllBytes(complete.file) : null;
      } finally {
        complete.io.unlock();
      }
      if (data == null) {
        logger.warn("{} is not what was received, not installed", complete.file);
      } else if (Arrays.equals(
          serverContext.getUpdateVerifier().digest(data), complete.offered.getDigest())) {
        delete(complete.file);
        updates.install(complete.artifact, complete.offered, data);
        // a newer one may be there already, installed through another node of the process
        installed = recorded(complete.artifact) >= complete.offered.getTimestamp();
        failed = !installed;
      } else {
        failed = false;
        logger.warn(
            "{} update from {} rejected: not the signed file", complete.artifact, complete.peer);
        refuse(complete.peer, "update that is not the signed file");
      }
    } catch (IOException e) {
      logger.warn("could not read {} to install it", complete.file, e);
      Log.sentry(e);
    } finally {
      // our own disk, not the sender: it is not asked again at once
      if (failed) {
        pauseAfterWriteError();
      }
      if (installed) {
        startPausesOver(complete.peer);
        forgetOffers(complete.artifact, complete.offered.getTimestamp());
      }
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

  /**
   * Drops the offers the record of the process has caught up with, which another of its nodes may
   * have moved. Touches no file. Holds the lock of this.
   */
  private void forgetRecorded() {
    for (Artifact artifact : Artifact.values()) {
      forgetOffers(artifact, recorded(artifact));
    }
  }

  /** The timestamp the process has recorded, 0 for none; one from the future counts as none. */
  private long recorded(Artifact artifact) {
    UpdateRecord recorded = updates.record(artifact);
    return recorded == null
            || recorded.getTimestamp() > System.currentTimeMillis() + MAX_FUTURE_SKEW_MS
        ? 0
        : recorded.getTimestamp();
  }

  /** The offers that are not newer than what is installed now. */
  private synchronized void forgetOffers(Artifact artifact, long installed) {
    for (Connection connection : connections.values()) {
      Offer kept = connection.offers.get(artifact);
      if (kept != null && kept.offered.getTimestamp() <= installed) {
        connection.offers.remove(artifact);
      }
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
            ended.io.lock();
            try {
              closeAndDelete(ended);
            } finally {
              ended.io.unlock();
            }
          });
    }
  }

  private static void closeAndDelete(Download ended) {
    try {
      ended.out.close();
    } catch (IOException e) {
      logger.warn("could not close {}", ended.file, e);
    }
    delete(ended.file);
  }

  private static void delete(Path file) {
    try {
      Files.deleteIfExists(file);
    } catch (IOException e) {
      logger.warn("could not delete {}", file, e);
    }
  }

  /** A broken rule closes the connection and blocks the node. */
  private void refuse(Peer peer, String reason) {
    logger.warn("disconnecting {}: {}", peer, reason);
    synchronized (this) {
      sender(peer).block(nanoClock.getAsLong(), REFUSAL);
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
