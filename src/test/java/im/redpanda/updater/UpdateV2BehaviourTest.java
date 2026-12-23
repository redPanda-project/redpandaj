package im.redpanda.updater;

import static im.redpanda.updater.UpdateV2Rig.NEW_APK;
import static im.redpanda.updater.UpdateV2Rig.NEW_JAR;
import static im.redpanda.updater.UpdateV2Rig.TS;
import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.Command;
import im.redpanda.crypto.policy.UpdateStatement.Artifact;
import im.redpanda.identity.NodeId;
import im.redpanda.transport.Peer;
import im.redpanda.updater.UpdateV2Rig.Node;
import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

/** What a node does with commands 9–19 without ("off") and with ("on") an update verifier. */
class UpdateV2BehaviourTest {

  private static final long OLD_TS = TS - 10_000;

  @TempDir File directory;

  private static final NodeId UPDATER_KEY = new NodeId();

  private static byte[] oldSignature(long timestamp, byte[] file) {
    return UPDATER_KEY.sign(
        ByteBuffer.allocate(8 + file.length).putLong(timestamp).put(file).array());
  }

  /** A node that holds jar and apk, both with a v2 record and a matching old signature. */
  private static Node holder(UpdateV2Rig rig, boolean version2) throws IOException {
    Updater.setPublicUpdaterKeyForTests(UPDATER_KEY);
    Node node = rig.node("holder", version2);
    node.write(node.jar, NEW_JAR, TS - 1_000);
    node.write(node.apk, NEW_APK, TS - 1_000);
    var settings = node.context.getLocalSettings();
    settings.setUpdateTimestamp(OLD_TS);
    settings.setUpdateSignature(oldSignature(OLD_TS, NEW_JAR));
    settings.setUpdateAndroidTimestamp(OLD_TS);
    settings.setUpdateAndroidSignature(oldSignature(OLD_TS, NEW_APK));
    settings.setUpdateV2(UpdateV2Rig.record(Artifact.NODE_JAR, TS, NEW_JAR));
    settings.setUpdateAndroidV2(UpdateV2Rig.record(Artifact.APK, TS, NEW_APK));
    return node;
  }

  /** As after an update in format v2: the old signatures are of other files. */
  private static void outdateOldSignatures(Node node) {
    var settings = node.context.getLocalSettings();
    settings.setUpdateSignature(oldSignature(OLD_TS, UpdateV2Rig.OLD_JAR));
    settings.setUpdateAndroidSignature(oldSignature(OLD_TS, UpdateV2Rig.OLD_JAR));
  }

  private static byte[] ask(Node node, Peer peer, byte... command) {
    assertThat(node.receive(peer, command)).isZero();
    return node.sent(peer);
  }

  private static byte[] timestampFrame(byte command, long timestamp) {
    return ByteBuffer.allocate(9).put(command).putLong(timestamp).array();
  }

  private static byte[] concat(byte[] first, byte[] second) {
    return ByteBuffer.allocate(first.length + second.length).put(first).put(second).array();
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void command9IsAnsweredWithTheTimestampAndWithTheMarkerIfOn(boolean version2) throws Exception {
    try (UpdateV2Rig rig = new UpdateV2Rig(directory)) {
      Node node = holder(rig, version2);
      byte[] timestamp = timestampFrame(Command.UPDATE_ANSWER_TIMESTAMP, OLD_TS);
      byte[] marker = timestampFrame(Command.UPDATE_ANSWER_TIMESTAMP, UpdateV2Codec.V2_MARKER);

      byte[] answer = ask(node, node.connect(), Command.UPDATE_REQUEST_TIMESTAMP);

      assertThat(answer).isEqualTo(version2 ? concat(timestamp, marker) : timestamp);

      Peer lightClient = node.connect();
      lightClient.setLightClient(true);
      assertThat(ask(node, lightClient, Command.UPDATE_REQUEST_TIMESTAMP)).isEqualTo(timestamp);
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void anOldSignatureOfAnotherFileIsNotAdvertisedIfOn(boolean version2) throws Exception {
    try (UpdateV2Rig rig = new UpdateV2Rig(directory)) {
      Node node = holder(rig, version2);
      // ask once before, so that a remembered result would show
      ask(node, node.connect(), Command.UPDATE_REQUEST_TIMESTAMP);
      outdateOldSignatures(node);
      long expected = version2 ? -1 : OLD_TS;

      byte[] jar = ask(node, node.connect(), Command.UPDATE_REQUEST_TIMESTAMP);
      byte[] apk = ask(node, node.connect(), Command.ANDROID_UPDATE_REQUEST_TIMESTAMP);

      assertThat(ByteBuffer.wrap(jar).getLong(1)).isEqualTo(expected);
      assertThat(apk).isEqualTo(timestampFrame(Command.ANDROID_UPDATE_ANSWER_TIMESTAMP, expected));
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"exception", "error", "jar too large for an array"})
  void theMarkerIsSentAlsoIfTheCheckOfTheOldSignatureFails(String what) throws Exception {
    try (UpdateV2Rig rig = new UpdateV2Rig(directory)) {
      Node node = holder(rig, true);
      if (what.startsWith("jar")) {
        // sparse: reading it ends in an OutOfMemoryError before anything is allocated
        try (RandomAccessFile file = new RandomAccessFile(node.jar, "rw")) {
          file.setLength(3L << 30);
        }
      } else {
        Updater.setPublicUpdaterKeyForTests(
            new NodeId() {
              @Override
              public boolean verify(byte[] bytes, byte[] signature) {
                if (what.equals("error")) {
                  throw new AssertionError("thrown on purpose");
                }
                throw new IllegalStateException("thrown on purpose");
              }
            });
      }

      assertThat(ask(node, node.connect(), Command.UPDATE_REQUEST_TIMESTAMP))
          .isEqualTo(
              concat(
                  timestampFrame(Command.UPDATE_ANSWER_TIMESTAMP, -1),
                  timestampFrame(Command.UPDATE_ANSWER_TIMESTAMP, UpdateV2Codec.V2_MARKER)));
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void command13IsAnsweredWithTheTimestampOfAMatchingSignature(boolean version2) throws Exception {
    try (UpdateV2Rig rig = new UpdateV2Rig(directory)) {
      Node node = holder(rig, version2);

      assertThat(ask(node, node.connect(), Command.ANDROID_UPDATE_REQUEST_TIMESTAMP))
          .isEqualTo(timestampFrame(Command.ANDROID_UPDATE_ANSWER_TIMESTAMP, OLD_TS));
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aNewerOldTimestampStartsADownloadOnlyIfOff(boolean version2) throws Exception {
    try (UpdateV2Rig rig = new UpdateV2Rig(directory)) {
      Node node = rig.node("receiver", version2);
      Peer peer = node.connect();
      long offered = System.currentTimeMillis();

      byte[] jar = ask(node, peer, timestampFrame(Command.UPDATE_ANSWER_TIMESTAMP, offered));
      byte[] apk =
          ask(node, peer, timestampFrame(Command.ANDROID_UPDATE_ANSWER_TIMESTAMP, offered));

      assertThat(jar)
          .isEqualTo(version2 ? new byte[0] : new byte[] {Command.UPDATE_REQUEST_CONTENT});
      assertThat(apk)
          .isEqualTo(version2 ? new byte[0] : new byte[] {Command.ANDROID_UPDATE_REQUEST_CONTENT});
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void theMarkerStartsOffersOncePerConnectionIfOn(boolean version2) throws Exception {
    try (UpdateV2Rig rig = new UpdateV2Rig(directory)) {
      Node node = holder(rig, version2);
      Peer peer = node.connect();
      byte[] marker = timestampFrame(Command.UPDATE_ANSWER_TIMESTAMP, UpdateV2Codec.V2_MARKER);

      byte[] first = ask(node, peer, marker);
      byte[] second = ask(node, peer, marker);

      assertThat(second).isEmpty();
      if (!version2) {
        assertThat(first).isEmpty();
        return;
      }
      ByteBuffer offers = ByteBuffer.wrap(first);
      for (Artifact artifact : Artifact.values()) {
        assertThat(offers.get()).isEqualTo(Command.UPDATE_V2_OFFER);
        UpdateV2Codec.Offer offer = (UpdateV2Codec.Offer) UpdateV2Codec.readOffer(offers);
        assertThat(offer.artifact()).isEqualTo(artifact.code());
        assertThat(offer.timestamp()).isEqualTo(TS);
        offers.position(offers.position() + offer.consumed() - 1);
      }
      assertThat(offers.hasRemaining()).isFalse();

      // a new connection of the same peer is offered to again
      node.reconnect(peer);
      assertThat(ask(node, peer, marker)).isEqualTo(first);

      Peer lightClient = node.connect();
      lightClient.setLightClient(true);
      assertThat(ask(node, lightClient, marker)).isEmpty();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void onlyAValidRecordOfTheFileIsOffered(boolean changedFile) throws Exception {
    try (UpdateV2Rig rig = new UpdateV2Rig(directory)) {
      Node node = holder(rig, true);
      if (changedFile) {
        node.write(node.jar, UpdateV2Rig.OLD_JAR, TS - 500);
        node.write(node.apk, UpdateV2Rig.OLD_JAR, TS - 500);
      } else {
        node.context.getLocalSettings().setUpdateV2(null);
        node.context.getLocalSettings().setUpdateAndroidV2(null);
      }

      assertThat(
              ask(
                  node,
                  node.connect(),
                  timestampFrame(Command.UPDATE_ANSWER_TIMESTAMP, UpdateV2Codec.V2_MARKER)))
          .isEmpty();
    }
  }

  /** The digest of a file is remembered, but not past a change of the file. */
  @Test
  void aFileThatChangedSinceItWasOfferedIsNotOfferedAgain() throws Exception {
    try (UpdateV2Rig rig = new UpdateV2Rig(directory)) {
      Node node = holder(rig, true);
      byte[] marker = timestampFrame(Command.UPDATE_ANSWER_TIMESTAMP, UpdateV2Codec.V2_MARKER);
      assertThat(ask(node, node.connect(), marker)).isNotEmpty();

      node.write(node.jar, UpdateV2Rig.OLD_JAR, TS - 500);
      node.write(node.apk, UpdateV2Rig.OLD_JAR, TS - 500);

      assertThat(ask(node, node.connect(), marker)).isEmpty();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void commands11And15AreServedIfOnOnlyForTheSignedFile(boolean version2) throws Exception {
    try (UpdateV2Rig rig = new UpdateV2Rig(directory)) {
      Node node = holder(rig, version2);

      assertThat(ask(node, node.connect(), Command.UPDATE_REQUEST_CONTENT))
          .startsWith(Command.UPDATE_ANSWER_CONTENT)
          .endsWith(NEW_JAR);

      outdateOldSignatures(node);
      byte[] jar = ask(node, node.connect(), Command.UPDATE_REQUEST_CONTENT);
      byte[] apk = ask(node, node.connect(), Command.ANDROID_UPDATE_REQUEST_CONTENT);

      // command 15 verifies in both positions, command 11 only if on
      assertThat(apk).isEmpty();
      assertThat(jar.length == 0).isEqualTo(version2);
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void theHttpEndpointServesIfOnOnlyTheSignedApk(boolean version2) throws Exception {
    try (UpdateV2Rig rig = new UpdateV2Rig(directory)) {
      Node node = holder(rig, version2);
      node.use();
      HTTPServer server = new HTTPServer(node.context, 0);
      server.run();
      try {
        assertThat(httpStatus(server)).isEqualTo(200);

        outdateOldSignatures(node);

        assertThat(httpStatus(server)).isEqualTo(version2 ? 404 : 200);
      } finally {
        server.stopServer();
      }
    }
  }

  private static int httpStatus(HTTPServer server) throws Exception {
    HttpRequest request =
        HttpRequest.newBuilder(
                URI.create("http://127.0.0.1:" + server.boundPort() + "/android.apk.signed"))
            .build();
    try (HttpClient client = HttpClient.newHttpClient()) {
      return client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void commands12And16InstallOnlyIfOff(boolean version2) throws Exception {
    try (UpdateV2Rig rig = new UpdateV2Rig(directory)) {
      Updater.setPublicUpdaterKeyForTests(UPDATER_KEY);
      Node node = rig.node("receiver", version2);
      Peer peer = node.connect();
      long timestamp = System.currentTimeMillis();

      assertThat(node.receive(peer, content(Command.UPDATE_ANSWER_CONTENT, timestamp, NEW_JAR)))
          .isZero();
      assertThat(
              node.receive(
                  peer, content(Command.ANDROID_UPDATE_ANSWER_CONTENT, timestamp, NEW_APK)))
          .isZero();

      assertThat(peer.isConnected()).isTrue();
      assertThat(node.install.exists()).isEqualTo(!version2);
      assertThat(node.apk.exists()).isEqualTo(!version2);
      assertThat(node.context.getLocalSettings().getUpdateTimestamp())
          .isEqualTo(version2 ? -1 : timestamp);
      if (!version2) {
        assertThat(rig.awaitRestart()).isTrue();
        assertThat(Files.readAllBytes(node.install.toPath())).isEqualTo(NEW_JAR);
      }
    }
  }

  private static byte[] content(byte command, long timestamp, byte[] file) {
    byte[] signature = oldSignature(timestamp, file);
    return ByteBuffer.allocate(1 + 8 + 4 + signature.length + file.length)
        .put(command)
        .putLong(timestamp)
        .putInt(file.length)
        .put(signature)
        .put(file)
        .array();
  }

  /** The commands 17–19 are unknown ones if off: the node disconnects, as before. */
  @ParameterizedTest
  @EnumSource(Artifact.class)
  void commands17To19AreUnknownIfOff(Artifact artifact) throws Exception {
    try (UpdateV2Rig rig = new UpdateV2Rig(directory)) {
      Node node = holder(rig, false);
      var record = UpdateV2Rig.record(artifact, TS, artifact == Artifact.APK ? NEW_APK : NEW_JAR);
      for (ByteBuffer frame :
          new ByteBuffer[] {
            UpdateV2Codec.offer(
                artifact.code(),
                UpdateV2Rig.PROFILE,
                TS,
                record.getDigest(),
                record.getSignatureBlock()),
            UpdateV2Codec.request(artifact.code(), UpdateV2Rig.PROFILE, TS),
            UpdateV2Codec.answer(artifact.code(), UpdateV2Rig.PROFILE, TS, NEW_JAR)
          }) {
        Peer peer = node.connect();
        node.receive(peer, frame);
        assertThat(peer.isConnected()).isFalse();
        assertThat(node.install).doesNotExist();
      }
    }
  }
}
