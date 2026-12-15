package im.redpanda.golden;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.Command;
import im.redpanda.core.LocalSettings;
import im.redpanda.core.ServerContext;
import im.redpanda.transport.InboundCommandProcessor;
import im.redpanda.updater.Updater;
import im.redpanda.updater.UpdaterTestSupport;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The update signature at handler level: what {@code JarUpdateHandler} and {@code ApkUpdateHandler}
 * verify when a peer delivers an update (wire commands 12 and 16, {@code [8 timestamp][4 length][64
 * signature][file]}). Both assemble the signed bytes themselves — {@code [8 timestamp BE][file]} —
 * so the layout is pinned here through the handlers, not only through {@code NodeId.verify} as in
 * {@link UpdateSignatureGoldenTest}: an update signed over exactly those bytes is installed, the
 * same file with a signature over anything else (the file alone, another timestamp, the other
 * order) is not.
 *
 * <p>The handlers verify against the hard-coded key of the core developers; the test key gets in
 * through the same-package bridge {@link UpdaterTestSupport}, which only calls the test hooks that
 * exist for {@code UpdateHardeningTest}. The signatures are made by {@link Reference} (plain RFC
 * 8032), independent of the node's signer. The timestamp is one millisecond above the node's
 * build-time floor, so the test survives a raised floor; that is why the signatures are computed
 * and not checked in (the checked-in one is in {@code update-signature.golden}).
 *
 * <p>Production API used: {@code new InboundCommandProcessor(ServerContext)}, {@code
 * parseCommand(byte, ByteBuffer, Peer)}, {@code ServerContext.buildDefaultServerContext / setPort /
 * getLocalSettings}, {@code LocalSettings.getUpdateTimestamp / getUpdateSignature /
 * getUpdateAndroidTimestamp / getUpdateAndroidSignature / settingsFile / tmpSettingsFile}, {@code
 * Updater.MIN_UPDATE_TIMESTAMP_MS}, the system properties {@code redpanda.update.install.path /
 * .jar.path / .apk.path}, plus {@link UpdaterTestSupport} and the peer plumbing of {@link
 * Fixtures}.
 */
class UpdateHandlerGoldenTest {

  private static final int PORT = 49823;

  private static final String INSTALL_PATH_PROPERTY = "redpanda.update.install.path";
  private static final String JAR_PATH_PROPERTY = "redpanda.update.jar.path";
  private static final String APK_PATH_PROPERTY = "redpanda.update.apk.path";

  private static final String SIGNER = "update-signer";
  private static final long TIMESTAMP = Updater.MIN_UPDATE_TIMESTAMP_MS + 1;
  private static final byte[] FILE = Fixtures.counting(0x50, 4096);

  @TempDir Path directory;

  private Path installedJar;
  private Path installedApk;
  private ServerContext node;
  private UpdaterTestSupport.Session updater;

  @BeforeEach
  void setUp() {
    installedJar = directory.resolve("update");
    installedApk = directory.resolve("android.apk");
    System.setProperty(INSTALL_PATH_PROPERTY, installedJar.toString());
    System.setProperty(APK_PATH_PROPERTY, installedApk.toString());
    // "the jar this node runs": absent, so its age does not raise the floor
    System.setProperty(JAR_PATH_PROPERTY, directory.resolve("redpanda.jar").toString());
    node = ServerContext.buildDefaultServerContext();
    node.setPort(PORT);
    updater = UpdaterTestSupport.trust(Fixtures.publicIdentity(SIGNER));
  }

  @AfterEach
  void tearDown() {
    updater.close();
    // buildDefaultServerContext() gave the node a memory-backed NodeStore with an expiry executor
    node.getNodeStore().close();
    System.clearProperty(INSTALL_PATH_PROPERTY);
    System.clearProperty(APK_PATH_PROPERTY);
    System.clearProperty(JAR_PATH_PROPERTY);
    LocalSettings.settingsFile(PORT).delete();
    LocalSettings.tmpSettingsFile(PORT).delete();
  }

  private static byte[] timestampThenFile(long timestamp, byte[] file) {
    return ByteBuffer.allocate(8 + file.length).putLong(timestamp).put(file).array();
  }

  private static byte[] sign(byte[] signedBytes) {
    return Reference.ed25519Sign(Fixtures.seed(SIGNER), signedBytes);
  }

  /** Signatures by the trusted key that must <b>not</b> make the handler accept the update. */
  private static byte[][] signaturesOverOtherBytes() {
    return new byte[][] {
      sign(FILE), // the file without the timestamp
      sign(timestampThenFile(TIMESTAMP + 1, FILE)), // another timestamp
      sign(ByteBuffer.allocate(FILE.length + 8).put(FILE).putLong(TIMESTAMP).array()), // swapped
      sign(Reference.sha256(timestampThenFile(TIMESTAMP, FILE))), // a pre-hash
      Reference.ed25519Sign(Fixtures.seed("alice"), timestampThenFile(TIMESTAMP, FILE)), // signer
    };
  }

  /** Delivers the update; returns what the handler reports as consumed. */
  private int deliver(byte command, byte[] signature) {
    ByteBuffer content =
        ByteBuffer.allocate(8 + 4 + signature.length + FILE.length)
            .putLong(TIMESTAMP)
            .putInt(FILE.length)
            .put(signature)
            .put(FILE);
    content.flip();
    return new InboundCommandProcessor(node).parseCommand(command, content, Fixtures.client(9901));
  }

  @Test
  void aJarUpdateIsInstalledOnlyWithASignatureOverTimestampAndFile() throws Exception {
    int frameLength = 1 + 8 + 4 + 64 + FILE.length;
    long timestampBefore = node.getLocalSettings().getUpdateTimestamp();
    assertThat(timestampBefore).isLessThan(TIMESTAMP);

    for (byte[] signature : signaturesOverOtherBytes()) {
      assertThat(deliver(Command.UPDATE_ANSWER_CONTENT, signature)).isEqualTo(frameLength);
      assertThat(installedJar).doesNotExist();
      assertThat(node.getLocalSettings().getUpdateTimestamp()).isEqualTo(timestampBefore);
      assertThat(node.getLocalSettings().getUpdateSignature()).isNull();
    }

    byte[] signature = sign(timestampThenFile(TIMESTAMP, FILE));
    assertThat(deliver(Command.UPDATE_ANSWER_CONTENT, signature)).isEqualTo(frameLength);

    assertThat(Files.readAllBytes(installedJar)).isEqualTo(FILE);
    assertThat(node.getLocalSettings().getUpdateTimestamp()).isEqualTo(TIMESTAMP);
    assertThat(node.getLocalSettings().getUpdateSignature()).isEqualTo(signature);
    assertThat(updater.awaitRestartTrigger(30)).as("the install triggers a restart").isTrue();
  }

  @Test
  void anApkUpdateIsInstalledOnlyWithASignatureOverTimestampAndFile() throws Exception {
    int frameLength = 1 + 8 + 4 + 64 + FILE.length;
    long timestampBefore = node.getLocalSettings().getUpdateAndroidTimestamp();
    assertThat(timestampBefore).isLessThan(TIMESTAMP);

    for (byte[] signature : signaturesOverOtherBytes()) {
      assertThat(deliver(Command.ANDROID_UPDATE_ANSWER_CONTENT, signature)).isEqualTo(frameLength);
      assertThat(installedApk).doesNotExist();
      assertThat(node.getLocalSettings().getUpdateAndroidTimestamp()).isEqualTo(timestampBefore);
      assertThat(node.getLocalSettings().getUpdateAndroidSignature()).isNull();
    }

    byte[] signature = sign(timestampThenFile(TIMESTAMP, FILE));
    assertThat(deliver(Command.ANDROID_UPDATE_ANSWER_CONTENT, signature)).isEqualTo(frameLength);

    assertThat(Files.readAllBytes(installedApk)).isEqualTo(FILE);
    assertThat(node.getLocalSettings().getUpdateAndroidTimestamp()).isEqualTo(TIMESTAMP);
    assertThat(node.getLocalSettings().getUpdateAndroidSignature()).isEqualTo(signature);
  }
}
