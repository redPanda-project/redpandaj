package im.redpanda.updater;

import static im.redpanda.updater.UpdateV2Rig.NEW_APK;
import static im.redpanda.updater.UpdateV2Rig.NEW_JAR;
import static im.redpanda.updater.UpdateV2Rig.PROFILE;
import static im.redpanda.updater.UpdateV2Rig.TS;
import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.Command;
import im.redpanda.core.UpdateRecord;
import im.redpanda.crypto.policy.TestRoots;
import im.redpanda.crypto.policy.UpdateStatement;
import im.redpanda.crypto.policy.UpdateStatement.Artifact;
import im.redpanda.crypto.proto.SignatureBlock;
import im.redpanda.ops.Settings;
import im.redpanda.transport.Peer;
import im.redpanda.transport.PeerTestSupport;
import im.redpanda.updater.UpdateV2Rig.Node;
import java.io.File;
import java.nio.ByteBuffer;
import java.util.Arrays;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Every offer, request and answer a node with an update verifier does not take. */
class UpdateV2RejectionTest {

  @TempDir File directory;

  private static final UpdateRecord JAR = UpdateV2Rig.record(Artifact.NODE_JAR, TS, NEW_JAR);

  private static ByteBuffer offer(int artifact, int profile, UpdateRecord record, byte[] block) {
    return UpdateV2Codec.offer(artifact, profile, record.getTimestamp(), record.getDigest(), block);
  }

  private static ByteBuffer offer(UpdateRecord record) {
    return offer(1, PROFILE, record, record.getSignatureBlock());
  }

  private static ByteBuffer answer(byte[] file) {
    return UpdateV2Codec.answer(1, PROFILE, TS, file);
  }

  private static byte[] requestOfJar() {
    ByteBuffer request = UpdateV2Codec.request(1, PROFILE, TS);
    return request.array();
  }

  /** Feeds the frame and tells what the node queued in return; nothing is left over. */
  private static byte[] take(Node node, Peer peer, ByteBuffer frame) {
    assertThat(node.receive(peer, frame)).isZero();
    assertThat(peer.isConnected()).isTrue();
    return node.sent(peer);
  }

  private static void nothingInstalled(Node node) {
    assertThat(node.install).doesNotExist();
    assertThat(new File(node.install.getParentFile(), "tmp_redpanda.jar")).doesNotExist();
    assertThat(node.context.getLocalSettings().getUpdateV2()).isNull();
  }

  // --- 17 ---------------------------------------------------------------------------------------

  @Test
  void anOfferIsTakenByAReceiverWithoutRecord() throws Exception {
    try (UpdateV2Rig rig = new UpdateV2Rig(directory)) {
      Node node = rig.receiver("b");

      assertThat(take(node, node.connect(), offer(JAR))).isEqualTo(requestOfJar());
    }
  }

  @Test
  void aLightClientIsDisconnectedForAnOfferOrARequest() throws Exception {
    try (UpdateV2Rig rig = new UpdateV2Rig(directory)) {
      Node node = rig.receiver("b");
      for (ByteBuffer frame :
          new ByteBuffer[] {offer(JAR), UpdateV2Codec.request(1, PROFILE, TS)}) {
        Peer peer = node.connect();
        peer.setLightClient(true);

        node.receive(peer, frame);

        assertThat(peer.isConnected()).isFalse();
      }
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {0, -1, 64 * 1024 + 1, Integer.MAX_VALUE})
  void anOfferWithABlockLengthOutOfRangeDisconnectsFromTheHeadAlone(int length) throws Exception {
    try (UpdateV2Rig rig = new UpdateV2Rig(directory)) {
      Node node = rig.receiver("b");
      Peer peer = node.connect();
      byte[] head = Arrays.copyOf(offer(JAR).array(), 1 + UpdateV2Codec.OFFER_HEAD_BYTES);
      ByteBuffer.wrap(head).putInt(head.length - 4, length);

      node.receive(peer, head);

      assertThat(peer.isConnected()).isFalse();
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"artifact", "profile", "future", "not the root's profile"})
  void aForeignOfferIsIgnored(String what) throws Exception {
    try (UpdateV2Rig rig = new UpdateV2Rig(directory)) {
      Node node = rig.receiver("b");
      byte[] digest = JAR.getDigest();
      byte[] block = JAR.getSignatureBlock();
      ByteBuffer frame =
          switch (what) {
            case "artifact" -> UpdateV2Codec.offer(3, PROFILE, TS, digest, block);
            case "profile" -> UpdateV2Codec.offer(1, 1, TS, digest, block);
            // signed as it should be: only its time speaks against it
            case "future" ->
                offer(
                    UpdateV2Rig.record(
                        Artifact.NODE_JAR, System.currentTimeMillis() + 25 * 3_600_000L, NEW_JAR));
            default -> {
              UpdateRecord other =
                  UpdateV2Rig.record(Artifact.NODE_JAR, TS, NEW_JAR, TestRoots.PRODUCTION);
              yield offer(1, 1, other, other.getSignatureBlock());
            }
          };

      Peer peer = node.connect();
      assertThat(take(node, peer, frame)).isEmpty();
      // ignored before the signature was looked at, so the connection may still offer
      assertThat(take(node, peer, offer(JAR))).isEqualTo(requestOfJar());
    }
  }

  @Test
  void anOfferNotAboveTheMinimumOfTheBuildIsIgnored() throws Exception {
    try (UpdateV2Rig rig = new UpdateV2Rig(directory)) {
      Node node = rig.receiver("b");
      long minimum = Updater.MIN_UPDATE_TIMESTAMP_MS;
      node.write(node.jar, UpdateV2Rig.OLD_JAR, minimum - 100_000);
      Peer peer = node.connect();

      assertThat(take(node, peer, offer(UpdateV2Rig.record(Artifact.NODE_JAR, minimum, NEW_JAR))))
          .isEmpty();
      assertThat(
              take(node, peer, offer(UpdateV2Rig.record(Artifact.NODE_JAR, minimum + 1, NEW_JAR))))
          .startsWith(Command.UPDATE_V2_REQUEST);
    }
  }

  @Test
  void aStoredRecordFromTheFutureDoesNotHoldBackUpdates() throws Exception {
    try (UpdateV2Rig rig = new UpdateV2Rig(directory)) {
      Node node = rig.receiver("b");
      node.context
          .getLocalSettings()
          .setUpdateV2(
              new UpdateRecord(PROFILE, Long.MAX_VALUE, JAR.getDigest(), JAR.getSignatureBlock()));

      assertThat(take(node, node.connect(), offer(JAR))).isEqualTo(requestOfJar());
    }
  }

  /** A record ahead of the clock counts as long as an offer of its time would be taken. */
  @Test
  void aStoredRecordSlightlyAheadOfTheClockHoldsBackOlderOffers() throws Exception {
    try (UpdateV2Rig rig = new UpdateV2Rig(directory)) {
      Node node = rig.receiver("b");
      long ahead = System.currentTimeMillis() + 23 * 3_600_000L;
      node.context
          .getLocalSettings()
          .setUpdateV2(new UpdateRecord(PROFILE, ahead, JAR.getDigest(), JAR.getSignatureBlock()));

      assertThat(take(node, node.connect(), offer(JAR))).isEmpty();
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"old timestamp", "v2 timestamp", "file time"})
  void anOfferNotAboveTheFloorIsIgnored(String what) throws Exception {
    try (UpdateV2Rig rig = new UpdateV2Rig(directory)) {
      Node node = rig.receiver("b");
      switch (what) {
        case "old timestamp" -> node.context.getLocalSettings().setUpdateTimestamp(TS);
        case "v2 timestamp" -> node.context.getLocalSettings().setUpdateV2(JAR);
        default -> node.write(node.jar, UpdateV2Rig.OLD_JAR, TS);
      }

      assertThat(take(node, node.connect(), offer(JAR))).isEmpty();
    }
  }

  @Test
  void withoutLoadingUpdatesTheJarIsIgnoredAndTheApkIsNot() throws Exception {
    try (UpdateV2Rig rig = new UpdateV2Rig(directory)) {
      Settings.loadUpdates = false;
      Node node = rig.receiver("b");
      UpdateRecord apk = UpdateV2Rig.record(Artifact.APK, TS, NEW_APK);

      assertThat(take(node, node.connect(), offer(JAR))).isEmpty();
      assertThat(take(node, node.connect(), offer(2, PROFILE, apk, apk.getSignatureBlock())))
          .startsWith(Command.UPDATE_V2_REQUEST);
    }
  }

  /** The signature is checked before anything is asked for. */
  @ParameterizedTest
  @ValueSource(
      strings = {
        "keys of another root",
        "first signature only",
        "old format",
        "another artifact",
        "another digest",
        "another timestamp"
      })
  void anOfferWithoutAValidSignatureIsNotRequested(String what) throws Exception {
    try (UpdateV2Rig rig = new UpdateV2Rig(directory)) {
      Node node = rig.receiver("b");
      ByteBuffer frame =
          switch (what) {
            case "keys of another root" ->
                offer(
                    1,
                    PROFILE,
                    JAR,
                    UpdateV2Rig.record(Artifact.NODE_JAR, TS, NEW_JAR, TestRoots.PRODUCTION)
                        .getSignatureBlock());
            case "first signature only" -> {
              SignatureBlock block = SignatureBlock.parseFrom(JAR.getSignatureBlock());
              yield offer(
                  1,
                  PROFILE,
                  JAR,
                  block.toBuilder().clearSigs().addSigs(block.getSigs(0)).build().toByteArray());
            }
            // the 64 bytes of commands 12 and 16
            case "old format" -> offer(1, PROFILE, JAR, new byte[64]);
            // the signature of an apk on an offer of a jar
            case "another artifact" ->
                offer(
                    1,
                    PROFILE,
                    JAR,
                    UpdateV2Rig.record(Artifact.APK, TS, NEW_JAR).getSignatureBlock());
            case "another digest" -> {
              byte[] digest = JAR.getDigest().clone();
              digest[0] ^= 1;
              yield UpdateV2Codec.offer(1, PROFILE, TS, digest, JAR.getSignatureBlock());
            }
            default ->
                UpdateV2Codec.offer(1, PROFILE, TS + 1, JAR.getDigest(), JAR.getSignatureBlock());
          };

      Peer peer = node.connect();
      assertThat(take(node, peer, frame)).isEmpty();
      // that connection is not heard again, another one is
      assertThat(take(node, peer, offer(JAR))).isEmpty();
      assertThat(take(node, node.connect(), offer(JAR))).isEqualTo(requestOfJar());
    }
  }

  @Test
  void aSecondOfferWhileARequestIsOpenIsIgnored() throws Exception {
    try (UpdateV2Rig rig = new UpdateV2Rig(directory)) {
      Node node = rig.receiver("b");
      Peer peer = node.connect();
      take(node, peer, offer(JAR));

      assertThat(take(node, peer, offer(JAR))).isEmpty();
      // the open request is still the one that is answered
      take(node, peer, answer(NEW_JAR));
      assertThat(node.install).hasBinaryContent(NEW_JAR);
      assertThat(rig.awaitRestart()).isTrue();
    }
  }

  /** The hold time of the rig is zero: the request below is given up on at once. */
  @Test
  void aConnectionThatDidNotDeliverGetsNoSecondSlotAndAnotherOneDoes() throws Exception {
    try (UpdateV2Rig rig = new UpdateV2Rig(directory)) {
      Node node = rig.receiver("b");
      Peer silent = node.connect();
      take(node, silent, offer(JAR));

      assertThat(take(node, silent, offer(JAR))).isEmpty();
      assertThat(take(node, node.connect(), offer(JAR))).isEqualTo(requestOfJar());
    }
  }

  // --- 18 ---------------------------------------------------------------------------------------

  @ParameterizedTest
  @ValueSource(strings = {"artifact", "profile", "timestamp", "no record"})
  void aRequestForSomethingElseIsIgnored(String what) throws Exception {
    try (UpdateV2Rig rig = new UpdateV2Rig(directory)) {
      Node node = rig.publisher("a");
      if (what.equals("no record")) {
        node.context.getLocalSettings().setUpdateV2(null);
      }
      ByteBuffer frame =
          switch (what) {
            case "artifact" -> UpdateV2Codec.request(3, PROFILE, TS);
            case "profile" -> UpdateV2Codec.request(1, 1, TS);
            case "timestamp" -> UpdateV2Codec.request(1, PROFILE, TS + 1);
            default -> UpdateV2Codec.request(1, PROFILE, TS);
          };

      assertThat(take(node, node.connect(), frame)).isEmpty();
    }
  }

  @Test
  void aRequestIsAnsweredOnlyWithTheSignedFile() throws Exception {
    try (UpdateV2Rig rig = new UpdateV2Rig(directory)) {
      Node node = rig.publisher("a");
      assertThat(take(node, node.connect(), UpdateV2Codec.request(1, PROFILE, TS)))
          .isEqualTo(answer(NEW_JAR).array());

      node.write(node.jar, UpdateV2Rig.OLD_JAR, TS - 500);
      assertThat(take(node, node.connect(), UpdateV2Codec.request(1, PROFILE, TS))).isEmpty();

      node.write(node.jar, new byte[UpdateStatement.MAX_FILE_BYTES + 1], TS - 500);
      assertThat(take(node, node.connect(), UpdateV2Codec.request(1, PROFILE, TS))).isEmpty();
    }
  }

  /** One upload per connection and artifact, until its frame has left the write buffer. */
  @Test
  void aSecondRequestIsIgnoredWhileTheFirstUploadIsInTheBuffer() throws Exception {
    try (UpdateV2Rig rig = new UpdateV2Rig(directory)) {
      Node node = rig.publisher("a");
      Peer peer = node.connect();
      // with a second buffer the queued frame counts as not sent yet
      PeerTestSupport.initWriteBufferCrypted(peer, 16);
      UpdateTransfer.updateTaskPool = task -> Thread.ofVirtual().start(task);
      ByteBuffer queued = PeerTestSupport.writeBuffer(peer);
      int frame = answer(NEW_JAR).remaining();
      int apkFrame = UpdateV2Codec.answer(2, PROFILE, TS, NEW_APK).remaining();

      node.receive(peer, UpdateV2Codec.request(1, PROFILE, TS));
      await(() -> queued.position() == frame);
      // ignored: the first one still counts
      node.receive(peer, UpdateV2Codec.request(1, PROFILE, TS));
      // the other artifact has its own count, and its turn when the buffer is drained
      node.receive(peer, UpdateV2Codec.request(2, PROFILE, TS));
      Thread.sleep(200);
      assertThat(queued.position()).isEqualTo(frame);

      queued.clear();
      await(() -> queued.position() > 0);
      Thread.sleep(200);
      assertThat(queued.get(1)).isEqualTo((byte) 2);
      assertThat(queued.position()).isEqualTo(apkFrame);
      queued.clear();

      await(
          () -> {
            node.receive(peer, UpdateV2Codec.request(1, PROFILE, TS));
            return queued.position() == frame;
          });
      queued.clear();
    }
  }

  private static void await(java.util.function.BooleanSupplier condition) throws Exception {
    long end = System.nanoTime() + 10_000_000_000L;
    while (!condition.getAsBoolean()) {
      assertThat(System.nanoTime()).isLessThan(end);
      Thread.sleep(20);
    }
  }

  // --- 19 ---------------------------------------------------------------------------------------

  @ParameterizedTest
  @ValueSource(strings = {"unrequested", "profile", "timestamp", "artifact", "no such artifact"})
  void anUnrequestedAnswerDisconnectsFromTheHeadAlone(String what) throws Exception {
    try (UpdateV2Rig rig = new UpdateV2Rig(directory)) {
      Node node = rig.receiver("b");
      Peer peer = node.connect();
      if (!what.equals("unrequested")) {
        take(node, peer, offer(JAR));
      }
      ByteBuffer frame =
          switch (what) {
            case "profile" -> UpdateV2Codec.answer(1, 1, TS, NEW_JAR);
            case "timestamp" -> UpdateV2Codec.answer(1, PROFILE, TS + 1, NEW_JAR);
            case "artifact" -> UpdateV2Codec.answer(2, PROFILE, TS, NEW_JAR);
            case "no such artifact" -> UpdateV2Codec.answer(3, PROFILE, TS, NEW_JAR);
            default -> answer(NEW_JAR);
          };

      node.receive(peer, Arrays.copyOf(frame.array(), 1 + UpdateV2Codec.ANSWER_HEAD_BYTES));

      assertThat(peer.isConnected()).isFalse();
      nothingInstalled(node);
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {0, -1, UpdateStatement.MAX_FILE_BYTES + 1, Integer.MAX_VALUE})
  void anAnswerOfALengthOutOfRangeDisconnectsFromTheHeadAlone(int length) throws Exception {
    try (UpdateV2Rig rig = new UpdateV2Rig(directory)) {
      Node node = rig.receiver("b");
      Peer peer = node.connect();
      take(node, peer, offer(JAR));
      byte[] head = Arrays.copyOf(answer(NEW_JAR).array(), 1 + UpdateV2Codec.ANSWER_HEAD_BYTES);
      ByteBuffer.wrap(head).putInt(head.length - 4, length);

      node.receive(peer, head);

      assertThat(peer.isConnected()).isFalse();
      nothingInstalled(node);
    }
  }

  /** A transfer that breaks off leaves no file; its rest completes it. */
  @Test
  void anIncompleteAnswerWritesNothing() throws Exception {
    try (UpdateV2Rig rig = new UpdateV2Rig(directory)) {
      Node node = rig.receiver("b");
      Peer peer = node.connect();
      take(node, peer, offer(JAR));
      byte[] frame = answer(NEW_JAR).array();

      int left = node.receive(peer, Arrays.copyOf(frame, frame.length - 1));

      assertThat(left).isEqualTo(frame.length - 1);
      assertThat(peer.isConnected()).isTrue();
      nothingInstalled(node);
      assertThat(node.jar).hasBinaryContent(UpdateV2Rig.OLD_JAR);

      assertThat(node.receive(peer, new byte[] {frame[frame.length - 1]})).isZero();
      assertThat(node.install).hasBinaryContent(NEW_JAR);
      assertThat(rig.awaitRestart()).isTrue();
    }
  }

  @Test
  void anotherFileThanTheSignedOneIsNotInstalledAndTheConnectionGetsNoSecondSlot()
      throws Exception {
    try (UpdateV2Rig rig = new UpdateV2Rig(directory)) {
      Node node = rig.receiver("b");
      Peer peer = node.connect();
      // a hold time long enough for the answer to arrive within it
      UpdateTransfer.downloadHoldMillis = 60_000;
      UpdateTransfer.updateTaskPool = task -> Thread.ofVirtual().start(task);
      node.receive(peer, offer(JAR));
      await(() -> PeerTestSupport.writeBuffer(peer).position() > 0);
      node.sent(peer);

      node.receive(peer, answer(UpdateV2Rig.OLD_JAR));
      // the slot is free again once the answer is refused
      await(() -> !UpdateTransfer.updateDownloadLock.isLocked());

      nothingInstalled(node);
      UpdateTransfer.updateTaskPool = UpdateTransfer.SAME_THREAD_TASK_POOL;
      // the requests below run on this thread and are never answered: do not sit out their hold
      UpdateTransfer.downloadHoldMillis = 0;
      assertThat(take(node, peer, offer(JAR))).isEmpty();
      // another connection does get it
      assertThat(take(node, node.connect(), offer(JAR))).isEqualTo(requestOfJar());
    }
  }

  @Test
  void aVersionThatIsNoLongerNewerIsNotInstalled() throws Exception {
    try (UpdateV2Rig rig = new UpdateV2Rig(directory)) {
      Node node = rig.receiver("b");
      Peer peer = node.connect();
      take(node, peer, offer(JAR));
      // a newer jar was put here while the answer was on its way
      node.write(node.jar, UpdateV2Rig.OLD_JAR, TS + 1);

      take(node, peer, answer(NEW_JAR));

      nothingInstalled(node);
    }
  }
}
