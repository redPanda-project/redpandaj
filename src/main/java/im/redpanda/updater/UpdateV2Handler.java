package im.redpanda.updater;

import static im.redpanda.updater.UpdateTransfer.MAX_FUTURE_SKEW_MS;
import static im.redpanda.updater.UpdateTransfer.appendToWriteBuffer;
import static im.redpanda.updater.UpdateTransfer.reporting;

import im.redpanda.core.Command;
import im.redpanda.core.LocalSettings;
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
import java.nio.channels.SocketChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.concurrent.TimeUnit;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * Software distribution in update format v2, for both artifacts: commands 17–19 and what a node
 * with an update verifier does instead of commands 9–16. Offer (17), request (18) and answer (19)
 * are each sent only in reply to the step before; the first offer follows the marker behind command
 * 10. Light clients take no part. Protocol 24 carries the same three commands in {@link
 * UpdateExchangeV24}, which shares what is known of the files and how one is installed.
 */
public class UpdateV2Handler {

  private static final Logger logger = LogManager.getLogger();

  private final ServerContext serverContext;

  public UpdateV2Handler(ServerContext serverContext) {
    this.serverContext = serverContext;
  }

  // ---------------------------------------------------------------------------------------------
  // instead of commands 9, 13 and on the marker
  // ---------------------------------------------------------------------------------------------

  /**
   * Answers command 9 or 13 with the timestamp of the old signature, or -1 if that signature is not
   * of the file we hold or could not be checked. Behind the answer to 9, a node also gets the
   * marker, whatever the check said.
   */
  void answerTimestampRequest(Artifact artifact, Peer peer) {
    SocketChannel channel = peer.getSocketChannel();
    boolean jar = artifact == Artifact.NODE_JAR;
    byte command = jar ? Command.UPDATE_ANSWER_TIMESTAMP : Command.ANDROID_UPDATE_ANSWER_TIMESTAMP;
    execute(
        "update-v2-answer-timestamp",
        () -> {
          LocalSettings settings = serverContext.getLocalSettings();
          long timestamp = -1;
          try {
            if (oldSignatureBelongs(artifact)) {
              timestamp =
                  jar ? settings.getUpdateTimestamp() : settings.getUpdateAndroidTimestamp();
            }
          } catch (Throwable e) {
            // an Error too: taking updates in format v2 must not depend on the old signature
            logger.warn("could not check the old signature of the {}", artifact, e);
            Log.sentry(e);
          }
          if (sameConnection(peer, channel)
              && peer.enqueueTimestamp(command, timestamp)
              && jar
              && !peer.isLightClient()) {
            peer.enqueueTimestamp(command, UpdateV2Codec.V2_MARKER);
          }
        });
  }

  private boolean oldSignatureBelongs(Artifact artifact) {
    LocalSettings settings = serverContext.getLocalSettings();
    boolean jar = artifact == Artifact.NODE_JAR;
    long timestamp = jar ? settings.getUpdateTimestamp() : settings.getUpdateAndroidTimestamp();
    byte[] signature = jar ? settings.getUpdateSignature() : settings.getUpdateAndroidSignature();
    Path file = file(artifact);
    if (signature == null || !Files.isReadable(file)) {
      return false;
    }
    try {
      return serverContext
          .getUpdateV2State()
          .oldSignature(
              artifact,
              file,
              timestamp,
              signature,
              () ->
                  UpdateTransfer.verifiesOldSignature(
                      timestamp, Files.readAllBytes(file), signature));
    } catch (IOException e) {
      logger.warn("could not read {} to check its signature", file, e);
      return false;
    }
  }

  /** The marker arrived: offers each artifact we hold a signature of, once per connection. */
  void sendOffers(Peer peer) {
    SocketChannel channel = peer.getSocketChannel();
    if (peer.isLightClient() || channel == null) {
      return;
    }
    for (Artifact artifact : Artifact.values()) {
      if (serverContext.getUpdateV2State().slot(channel, artifact).markOfferSent()) {
        execute("update-v2-offer", () -> sendOffer(artifact, peer, channel));
      }
    }
  }

  private void sendOffer(Artifact artifact, Peer peer, SocketChannel channel) {
    UpdateRecord record = record(artifact);
    Path file = file(artifact);
    if (record == null || !Files.isReadable(file)) {
      return;
    }
    UpdateVerifier verifier = serverContext.getUpdateVerifier();
    try {
      byte[] digest =
          serverContext
              .getUpdateV2State()
              .digest(artifact, file, () -> verifier.digest(Files.readAllBytes(file)));
      if (!Arrays.equals(digest, record.getDigest())) {
        logger.debug("our v2 signature is not of the file at {}, not offering it", file);
        return;
      }
    } catch (IOException e) {
      logger.warn("could not read {} to offer it", file, e);
      return;
    }
    if (sameConnection(peer, channel)) {
      appendToWriteBuffer(
          peer,
          UpdateV2Codec.offer(
              artifact.code(),
              record.getRootProfile(),
              record.getTimestamp(),
              record.getDigest(),
              record.getSignatureBlock()));
    }
  }

  // ---------------------------------------------------------------------------------------------
  // 17: they offer
  // ---------------------------------------------------------------------------------------------

  public int handleOffer(ByteBuffer readBuffer, Peer peer) {
    if (peer.isLightClient()) {
      return refuse(peer, "update offer from a light client");
    }
    UpdateV2Codec.Read read = UpdateV2Codec.readOffer(readBuffer);
    if (read instanceof UpdateV2Codec.Invalid invalid) {
      return refuse(peer, invalid.reason());
    }
    if (!(read instanceof UpdateV2Codec.Offer offer) || !offer.isComplete(readBuffer)) {
      return 0;
    }
    UpdateVerifier verifier = serverContext.getUpdateVerifier();
    Artifact artifact = Artifact.of(offer.artifact()).orElse(null);
    SocketChannel channel = peer.getSocketChannel();
    long timestamp = offer.timestamp();
    if (artifact == null
        || channel == null
        || offer.profile() != verifier.rootProfile()
        || timestamp > System.currentTimeMillis() + MAX_FUTURE_SKEW_MS
        || timestamp <= floor(artifact)
        || (artifact == Artifact.NODE_JAR && !Settings.isLoadUpdates())) {
      return offer.consumed();
    }
    byte[] block = new byte[offer.blockLength()];
    readBuffer
        .slice(readBuffer.position() + UpdateV2Codec.OFFER_HEAD_BYTES, block.length)
        .get(block);
    UpdateRecord offered = new UpdateRecord(offer.profile(), timestamp, offer.digest(), block);
    UpdateV2State.Slot slot = serverContext.getUpdateV2State().slot(channel, artifact);
    if (slot.beginOffer()) {
      execute(
          "update-v2-request",
          () -> {
            try {
              requestOffered(artifact, offered, peer, channel, slot);
            } finally {
              slot.endOffer();
            }
          });
    }
    return offer.consumed();
  }

  /**
   * Verifies the signature of an offer before anything is downloaded, then asks for the file and
   * holds the download slot until it is installed or refused, the connection ends or the hold time
   * runs out.
   */
  private void requestOffered(
      Artifact artifact,
      UpdateRecord offered,
      Peer peer,
      SocketChannel channel,
      UpdateV2State.Slot slot) {
    UpdateStatement statement =
        new UpdateStatement(
            artifact, offered.getRootProfile(), offered.getTimestamp(), offered.getDigest());
    if (!serverContext.getUpdateVerifier().verify(statement, offered.getSignatureBlock())) {
      // each costs a verification; an honest node sends one only if it was signed under another
      // root
      slot.fail();
      logger.warn("update offer {} from {} rejected: signature invalid", statement, peer);
      return;
    }
    UpdateTransfer.updateDownloadLock.lock();
    try {
      if (offered.getTimestamp() <= floor(artifact) || !sameConnection(peer, channel)) {
        return;
      }
      UpdateV2State.Pending pending = new UpdateV2State.Pending(offered);
      slot.await(pending);
      if (!appendToWriteBuffer(
          peer,
          UpdateV2Codec.request(
              artifact.code(), offered.getRootProfile(), offered.getTimestamp()))) {
        return;
      }
      logger.info(
          "our {} is outdated, requested the {} build from {}",
          artifact,
          offered.getTimestamp(),
          peer.getNodeId());
      long deadline =
          System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(UpdateTransfer.downloadHoldMillis);
      while (sameConnection(peer, channel) && System.nanoTime() - deadline < 0) {
        long slice = Math.min(deadline - System.nanoTime(), TimeUnit.SECONDS.toNanos(1));
        if (pending.done.await(slice, TimeUnit.NANOSECONDS)) {
          return;
        }
      }
      // unanswered: the request stays open, so this connection gets no second slot for it
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    } finally {
      UpdateTransfer.updateDownloadLock.unlock();
    }
  }

  // ---------------------------------------------------------------------------------------------
  // 18: they ask for what we offered
  // ---------------------------------------------------------------------------------------------

  public int handleRequest(ByteBuffer readBuffer, Peer peer) {
    if (peer.isLightClient()) {
      return refuse(peer, "update request from a light client");
    }
    if (!(UpdateV2Codec.readRequest(readBuffer) instanceof UpdateV2Codec.Request request)) {
      return 0;
    }
    Artifact artifact = Artifact.of(request.artifact()).orElse(null);
    SocketChannel channel = peer.getSocketChannel();
    UpdateRecord record = artifact == null ? null : record(artifact);
    if (channel == null
        || record == null
        || record.getRootProfile() != request.profile()
        || record.getTimestamp() != request.timestamp()) {
      return request.consumed();
    }
    UpdateV2State.Slot slot = serverContext.getUpdateV2State().slot(channel, artifact);
    if (slot.beginUpload()) {
      execute(
          "update-v2-upload",
          () -> {
            try {
              upload(artifact, record, peer, channel);
            } finally {
              slot.endUpload();
            }
          });
    }
    return request.consumed();
  }

  /** One upload at a time on this node; a slow one gives the next its turn after a minute. */
  private void upload(Artifact artifact, UpdateRecord record, Peer peer, SocketChannel channel) {
    UpdateTransfer.updateUploadLock.acquireUninterruptibly();
    try {
      if (!sameConnection(peer, channel) || !enqueueUpload(artifact, record, peer, channel)) {
        return;
      }
      awaitSent(peer, channel, TimeUnit.MILLISECONDS.toNanos(UpdateTransfer.uploadHoldMillis));
    } finally {
      UpdateTransfer.updateUploadLock.release();
    }
    // the upload of this connection counts until its frame has left the write buffer
    awaitSent(peer, channel, Long.MAX_VALUE);
  }

  /**
   * Reads, checks and queues the answer. A method of its own, so that neither the file nor the
   * frame is reachable while {@link #upload} waits for a slow connection.
   *
   * @return whether the frame was queued
   */
  private boolean enqueueUpload(
      Artifact artifact, UpdateRecord record, Peer peer, SocketChannel channel) {
    Path file = file(artifact);
    try {
      long size = Files.size(file);
      if (size < 1 || size > UpdateStatement.MAX_FILE_BYTES) {
        logger.warn(
            "not uploading {}: {} bytes, an update has 1 to {} bytes",
            file,
            size,
            UpdateStatement.MAX_FILE_BYTES);
        return false;
      }
      byte[] data = Files.readAllBytes(file);
      // over exactly the bytes that are sent
      if (!Arrays.equals(serverContext.getUpdateVerifier().digest(data), record.getDigest())) {
        logger.warn("not uploading {}: it is not the file our v2 signature is of", file);
        return false;
      }
      ByteBuffer frame =
          UpdateV2Codec.answer(
              artifact.code(), record.getRootProfile(), record.getTimestamp(), data);
      if (!sameConnection(peer, channel) || !appendToWriteBuffer(peer, frame)) {
        return false;
      }
      logger.info(
          "sent our {} ({}, {} bytes) to {}",
          artifact,
          record.getTimestamp(),
          data.length,
          peer.getNodeId());
      return true;
    } catch (IOException e) {
      logger.warn("could not read {} to upload it", file, e);
      Log.sentry(e);
      return false;
    }
  }

  private static void awaitSent(Peer peer, SocketChannel channel, long maxNanos) {
    long start = System.nanoTime();
    while (sameConnection(peer, channel)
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

  // ---------------------------------------------------------------------------------------------
  // 19: they deliver what we asked for
  // ---------------------------------------------------------------------------------------------

  public int handleAnswer(ByteBuffer readBuffer, Peer peer) {
    UpdateV2Codec.Read read = UpdateV2Codec.readAnswer(readBuffer);
    if (read instanceof UpdateV2Codec.Invalid invalid) {
      return refuse(peer, invalid.reason());
    }
    if (!(read instanceof UpdateV2Codec.Answer answer)) {
      return 0;
    }
    // decided by the head alone, before a buffer for the file is allocated
    Artifact artifact = Artifact.of(answer.artifact()).orElse(null);
    SocketChannel channel = peer.getSocketChannel();
    UpdateV2State.Slot slot =
        artifact == null || channel == null
            ? null
            : serverContext.getUpdateV2State().slot(channel, artifact);
    if (slot == null || !slot.awaits(answer.profile(), answer.timestamp())) {
      return refuse(peer, "unrequested update");
    }
    if (!answer.isComplete(readBuffer)) {
      return 0;
    }
    UpdateV2State.Pending pending = slot.take(answer.profile(), answer.timestamp());
    byte[] data = new byte[answer.fileLength()];
    readBuffer
        .slice(readBuffer.position() + UpdateV2Codec.ANSWER_HEAD_BYTES, data.length)
        .get(data);
    execute(
        "update-v2-install",
        () -> {
          try {
            if (Arrays.equals(
                serverContext.getUpdateVerifier().digest(data), pending.offered.getDigest())) {
              install(artifact, pending.offered, data);
            } else {
              slot.fail();
              logger.warn("{} update from {} rejected: not the signed file", artifact, peer);
            }
          } finally {
            pending.done.countDown();
          }
        });
    return answer.consumed();
  }

  /**
   * Stages, moves and records a verified file; the old timestamp and signature stay. A new jar
   * restarts the node.
   */
  void install(Artifact artifact, UpdateRecord record, byte[] data) {
    boolean jar = artifact == Artifact.NODE_JAR;
    UpdateTransfer.updateInstallLock.lock();
    try {
      if (record.getTimestamp() <= floor(artifact)) {
        logger.debug("{} update {} is no longer newer than us", artifact, record.getTimestamp());
        return;
      }
      UpdateTransfer.installThreadHookForTests.accept(Thread.currentThread());
      Path target = jar ? UpdateTransfer.updateInstallPath() : UpdateTransfer.updateApkPath();
      Path staged =
          jar
              ? UpdateTransfer.updateInstallTmpPath(target)
              : UpdateTransfer.updateApkTmpPath(target);
      try {
        Files.write(staged, data);
        UpdateTransfer.publishStagedFile(staged, target);
      } catch (IOException e) {
        logger.error("failed to install the {} update to '{}'", artifact, target, e);
        Log.sentry(e);
        return;
      }
      LocalSettings settings = serverContext.getLocalSettings();
      if (jar) {
        settings.setUpdateV2(record);
      } else {
        settings.setUpdateAndroidV2(record);
      }
      settings.save(serverContext.getPort());
      logger.info(
          "{} update verified and installed to '{}', new timestamp {}",
          artifact,
          target,
          record.getTimestamp());
      if (jar) {
        UpdateTransfer.restartSoon();
      }
    } finally {
      UpdateTransfer.updateInstallLock.unlock();
    }
  }

  // ---------------------------------------------------------------------------------------------

  /**
   * The newest timestamp we know of an artifact, from either signature, the file and the build:
   * only something above it is taken. A stored v2 record from the future does not count: no offer
   * of such a time is taken.
   */
  long floor(Artifact artifact) {
    LocalSettings settings = serverContext.getLocalSettings();
    boolean jar = artifact == Artifact.NODE_JAR;
    UpdateRecord record = record(artifact);
    long newestCredible = System.currentTimeMillis() + MAX_FUTURE_SKEW_MS;
    long recorded =
        Math.max(
            jar ? settings.getUpdateTimestamp() : settings.getUpdateAndroidTimestamp(),
            record == null || record.getTimestamp() > newestCredible ? 0 : record.getTimestamp());
    return Math.max(
        Math.max(recorded, file(artifact).toFile().lastModified()),
        Updater.MIN_UPDATE_TIMESTAMP_MS);
  }

  UpdateRecord record(Artifact artifact) {
    LocalSettings settings = serverContext.getLocalSettings();
    return artifact == Artifact.NODE_JAR ? settings.getUpdateV2() : settings.getUpdateAndroidV2();
  }

  /** The file of an artifact that we run or serve. */
  static Path file(Artifact artifact) {
    return artifact == Artifact.NODE_JAR
        ? UpdateTransfer.updateJarPath()
        : UpdateTransfer.updateApkPath();
  }

  private static boolean sameConnection(Peer peer, SocketChannel channel) {
    return peer.isConnected() && peer.getSocketChannel() == channel;
  }

  private static void execute(String name, Runnable task) {
    UpdateTransfer.updateTaskPool.execute(reporting(name, task));
  }

  private static int refuse(Peer peer, String reason) {
    logger.warn("disconnecting {}: {}", peer, reason);
    peer.disconnect(reason);
    return 0;
  }
}
