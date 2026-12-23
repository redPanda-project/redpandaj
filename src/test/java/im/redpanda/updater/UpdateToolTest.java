package im.redpanda.updater;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import im.redpanda.core.Command;
import im.redpanda.core.LocalSettings;
import im.redpanda.core.UpdateRecord;
import im.redpanda.crypto.policy.RootProfile;
import im.redpanda.crypto.policy.TestRoots;
import im.redpanda.crypto.policy.TrustedRoot;
import im.redpanda.crypto.policy.UpdateStatement;
import im.redpanda.crypto.policy.UpdateStatement.Artifact;
import im.redpanda.crypto.policy.UpdateVerifier;
import im.redpanda.crypto.suite.CountingRootRegistry;
import im.redpanda.crypto.suite.Protocol24Suites;
import im.redpanda.crypto.suite.SuiteRegistry;
import im.redpanda.identity.NodeId;
import im.redpanda.identity.crypt.Base58;
import im.redpanda.ops.Settings;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.PrintStream;
import java.io.RandomAccessFile;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.ServerSocketChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.zip.CRC32;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;
import java.util.zip.ZipOutputStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The signing tool for updates in format v2. TEST ROOTS AND TEST KEYS ONLY. */
class UpdateToolTest {

  /** A free port below the ephemeral range; also names the settings file of this class. */
  private static final int PORT = freePort();

  private static final long NOW = System.currentTimeMillis();

  /** The modification time of the files: recent. */
  private static final long MTIME = NOW - 10_000;

  /** What the node runs and what it serves, as small as such files can be. */
  private static final byte[] FILE = jarWith("a release");

  private static final byte[] APP = zip("AndroidManifest.xml", "an app");

  private static final String LOG4J = "org/apache/logging/log4j/LogManager.class";

  private static final String JAR_PATH = UpdateTransfer.JAR_PATH_PROPERTY;
  private static final String APK_PATH = UpdateTransfer.APK_PATH_PROPERTY;

  @TempDir Path directory;

  private final SuiteRegistry registry = new CountingRootRegistry(true).registry;
  private final NodeId updaterKey = new NodeId();
  private final ByteArrayOutputStream out = new ByteArrayOutputStream();
  private final ByteArrayOutputStream err = new ByteArrayOutputStream();
  private final StringBuilder printed = new StringBuilder();
  private Path jar;
  private Path apk;
  private Path keys;
  private String jarPathBefore;
  private String apkPathBefore;

  @BeforeEach
  void setUp() throws IOException {
    Updater.setPublicUpdaterKeyForTests(updaterKey);
    new File(Settings.SAVE_DIR).mkdirs();
    jar = file("redpanda.jar", FILE, MTIME);
    apk = file("android.apk", APP, MTIME);
    jarPathBefore = System.getProperty(JAR_PATH);
    apkPathBefore = System.getProperty(APK_PATH);
    handOut(jar, apk);
    keys = keyFile(TestRoots.TESTNET, TestRoots.TESTNET);
  }

  @AfterEach
  void tearDown() throws IOException {
    Updater.resetPublicUpdaterKeyForTests();
    restore(JAR_PATH, jarPathBefore);
    restore(APK_PATH, apkPathBefore);
    Files.deleteIfExists(LocalSettings.tmpSettingsFile(PORT).toPath());
    Files.deleteIfExists(settingsPath());
    assertNoKeyIn(printed.toString());
  }

  @Test
  void aWrongCallShowsTheUsageAndChangesNothing() throws Exception {
    byte[] before = settings();
    String[][] calls = {
      {},
      {"show"},
      {"sign"},
      {"sign", "--artifact", "jar", "--file", jar.toString()},
      {"sign", "--artifact", "jar", "--keys", keys.toString()},
      {"sign", "--file", jar.toString(), "--keys", keys.toString()},
      call("exe", jar),
      call("jar", jar, "--out", "x"),
      call("jar", jar, "--port", "0"),
      call("jar", jar, "--port", "65536"),
      call("jar", jar, "--port", "x"),
      call("jar", jar, "--timestamp", "now"),
      call("jar", jar, "--timestamp"),
      call("jar", jar, "--file", jar.toString()),
    };
    for (String[] call : calls) {
      assertThat(run(call)).as(String.join(" ", call)).isEqualTo(2);
      assertThat(errors()).startsWith("usage: UpdateTool sign");
    }
    assertThat(settingsPath()).hasBinaryContent(before);
  }

  @Test
  void theSizeIsCheckedBeforeAnythingIsRead() throws Exception {
    Path large = directory.resolve("large");
    try (RandomAccessFile file = new RandomAccessFile(large.toFile(), "rw")) {
      file.setLength(UpdateStatement.MAX_FILE_BYTES + 1L);
    }
    Path empty = file("empty", new byte[0], MTIME);
    keys = directory.resolve("no-keys");

    for (Path file : List.of(large, empty)) {
      assertThat(run(call("jar", file))).isEqualTo(1);
      assertThat(errors()).contains("1 to " + UpdateStatement.MAX_FILE_BYTES + " bytes");
    }
  }

  @Test
  void aFileThatIsNoRegularFileIsRefused() throws Exception {
    for (Path file : List.of(directory, directory.resolve("missing"))) {
      assertThat(run(call("jar", file))).isEqualTo(1);
      assertThat(errors()).contains("--file").doesNotContain(directory.toString());
    }
  }

  @Test
  void theKeysHaveToBeAKeyFileAndThoseOfTheRoot() throws Exception {
    byte[] before = settings();
    Path root = rootFile(TestRoots.PRODUCTION);

    assertThat(run(call("jar", jar, "--root", root.toString()))).isEqualTo(1);
    assertThat(errors()).contains("not those of the root file");

    assertThat(run(call("jar", jar, "--root", keys.toString()))).isEqualTo(1);
    assertThat(errors()).contains("not a redpanda-policy-root file");

    keys = keyFile(TestRoots.TESTNET, TestRoots.PRODUCTION);
    assertThat(run(call("jar", jar))).isEqualTo(1);
    assertThat(errors()).contains("do not belong to its private keys");

    keys = jar;
    assertThat(run(call("jar", jar))).isEqualTo(1);
    assertThat(errors()).contains("not a redpanda-root-keys file").doesNotContain("MANIFEST");

    assertThat(settingsPath()).hasBinaryContent(before);
  }

  @Test
  void theKeysOfTheNamedRootSign() throws Exception {
    settings();

    assertThat(run(call("jar", jar, "--root", rootFile(TestRoots.TESTNET).toString()))).isZero();
    assertThat(saved().getUpdateV2()).isNotNull();
  }

  @Test
  void withoutASettingsFileNothingIsCreated() throws Exception {
    assertThat(run(call("jar", jar))).isEqualTo(1);

    assertThat(errors()).contains("data/localSettings<port>.json").contains("nothing was changed");
    assertThat(settingsPath()).doesNotExist();
    assertThat(LocalSettings.tmpSettingsFile(PORT)).doesNotExist();
  }

  @Test
  void anUnreadableSettingsFileStaysAsItIs() throws Exception {
    for (String content :
        List.of(
            "not json",
            "{\"format\":\"redpanda-local-settings\",\"version\":1}",
            "{\"format\":\"redpanda-local-settings\",\"version\":1,\"identity\":[]}")) {
      Files.writeString(settingsPath(), content);

      assertThat(run(call("jar", jar))).isEqualTo(1);

      assertThat(errors()).contains("nothing was changed");
      assertThat(settingsPath()).hasContent(content);
    }
  }

  @Test
  void theTimestampIsAboveTheMinimumOfTheBuild() throws Exception {
    byte[] before = settings();
    long min = Updater.MIN_UPDATE_TIMESTAMP_MS;

    assertThat(run(call("jar", jar, "--timestamp", Long.toString(min)))).isEqualTo(1);
    assertThat(errors()).contains("above the minimum of this build, " + min);
    assertThat(settingsPath()).hasBinaryContent(before);

    assertThat(run(call("jar", jar, "--timestamp", Long.toString(min + 1)))).isZero();
    assertThat(saved().getUpdateV2().getTimestamp()).isEqualTo(min + 1);
  }

  @Test
  void theTimestampIsAtMostADayAhead() throws Exception {
    byte[] before = settings();
    Clock clock = Clock.fixed(Instant.ofEpochMilli(NOW), ZoneOffset.UTC);
    long limit = NOW + UpdateTransfer.MAX_FUTURE_SKEW_MS;

    assertThat(run(clock, call("jar", jar, "--timestamp", Long.toString(limit + 1)))).isEqualTo(1);
    assertThat(errors()).contains("more than a day ahead");
    assertThat(settingsPath()).hasBinaryContent(before);

    assertThat(run(clock, call("jar", jar, "--timestamp", Long.toString(limit)))).isZero();
  }

  @Test
  void theTimestampIsThatOfTheOldSignatureElseTheModificationTime() throws Exception {
    LocalSettings settings = new LocalSettings();
    settings.setUpdateTimestamp(MTIME - 5_000);
    settings.setUpdateSignature(oldSignature(MTIME - 5_000, FILE));
    // recorded for the apk, but not the signature of this file
    settings.setUpdateAndroidTimestamp(MTIME - 5_000);
    settings.setUpdateAndroidSignature(oldSignature(MTIME - 5_000, new byte[] {1}));
    settings.save(PORT);

    assertThat(run(call("jar", jar))).isZero();
    assertThat(printed()).contains("that of the signature of commands 9-16");
    assertThat(printed()).doesNotContain("warning");
    assertThat(run(call("apk", apk))).isZero();
    assertThat(printed())
        .contains("the modification time of the file")
        .contains("warning: the signature of commands 9-16 is not of this file");

    assertThat(saved().getUpdateV2().getTimestamp()).isEqualTo(MTIME - 5_000);
    assertThat(saved().getUpdateAndroidV2().getTimestamp()).isEqualTo(MTIME);

    assertThat(run(call("jar", jar, "--timestamp", Long.toString(NOW)))).isZero();
    assertThat(saved().getUpdateV2().getTimestamp()).isEqualTo(NOW);
    assertThat(printed()).contains("warning").contains("another timestamp, " + (MTIME - 5_000));

    // without the option the old timestamp would take the file back
    assertThat(run(call("jar", jar))).isEqualTo(1);
    assertThat(errors()).contains("already signed with the later timestamp " + NOW);
  }

  @Test
  void theRecordVerifiesForItsArtifactOnly() throws Exception {
    settings();

    assertThat(run(call("apk", apk))).isZero();

    UpdateRecord record = saved().getUpdateAndroidV2();
    assertThat(record.getRootProfile()).isEqualTo(TestRoots.TESTNET.profileId());
    assertThat(record.getDigest()).isEqualTo(MessageDigest.getInstance("SHA-512").digest(APP));
    assertThat(verifies(registry, Artifact.APK, record)).isTrue();
    assertThat(verifies(registry, Artifact.NODE_JAR, record)).isFalse();
    assertThat(saved().getUpdateV2()).isNull();
  }

  @Test
  void anotherFileNeedsANewerTimestampThanTheRecordOfFormatVersion2() throws Exception {
    settings();
    assertThat(run(call("jar", jar))).isZero();
    byte[] before = Files.readAllBytes(settingsPath());
    // nor does the same file go back
    assertThat(run(call("jar", jar, "--timestamp", Long.toString(MTIME - 1)))).isEqualTo(1);
    assertThat(errors()).contains("already signed with the later timestamp " + MTIME);

    Path other = file("other.jar", jarWith("another release"), MTIME);
    handOut(other, apk);
    for (long timestamp : new long[] {MTIME - 1, MTIME}) {
      assertThat(run(call("jar", other, "--timestamp", Long.toString(timestamp)))).isEqualTo(1);
      assertThat(errors()).contains("needs a newer timestamp");
    }
    assertThat(settingsPath()).hasBinaryContent(before);
    handOut(jar, apk);

    assertThat(run(call("jar", jar))).as("the same file again").isZero();
    handOut(other, apk);
    assertThat(run(call("jar", other, "--timestamp", Long.toString(MTIME + 1)))).isZero();
    assertThat(saved().getUpdateV2().getTimestamp()).isEqualTo(MTIME + 1);
  }

  /** Signed while the clock was wrong: the node does not count such a record either. */
  @Test
  void aRecordMoreThanADayAheadDoesNotBlockTheNextSignature() throws Exception {
    settings();
    long limit = NOW + UpdateTransfer.MAX_FUTURE_SKEW_MS;
    Clock wrong = Clock.fixed(Instant.ofEpochMilli(limit), ZoneOffset.UTC);
    Clock right = Clock.fixed(Instant.ofEpochMilli(NOW), ZoneOffset.UTC);

    assertThat(run(wrong, call("jar", jar, "--timestamp", Long.toString(limit)))).isZero();
    assertThat(run(right, call("jar", jar))).as("exactly a day ahead counts").isEqualTo(1);
    assertThat(errors()).contains("already signed with the later timestamp " + limit);

    assertThat(run(wrong, call("jar", jar, "--timestamp", Long.toString(limit + 1)))).isZero();
    assertThat(run(right, call("jar", jar))).isZero();
    assertThat(saved().getUpdateV2().getTimestamp()).isEqualTo(MTIME);
  }

  @Test
  void anotherFileNeedsANewerTimestampThanTheOldSignature() throws Exception {
    for (Artifact artifact : Artifact.values()) {
      boolean isJar = artifact == Artifact.NODE_JAR;
      LocalSettings settings = new LocalSettings();
      byte[] signature = oldSignature(MTIME, new byte[] {1});
      if (isJar) {
        settings.setUpdateTimestamp(MTIME);
        settings.setUpdateSignature(signature);
      } else {
        settings.setUpdateAndroidTimestamp(MTIME);
        settings.setUpdateAndroidSignature(signature);
      }
      settings.save(PORT);
      byte[] before = Files.readAllBytes(settingsPath());
      String name = isJar ? "jar" : "apk";
      Path file = isJar ? jar : apk;

      for (long timestamp : new long[] {MTIME - 1, MTIME}) {
        assertThat(run(call(name, file, "--timestamp", Long.toString(timestamp)))).isEqualTo(1);
        assertThat(errors()).contains("needs a newer timestamp");
      }
      assertThat(settingsPath()).hasBinaryContent(before);
      assertThat(run(call(name, file, "--timestamp", Long.toString(MTIME + 1)))).isZero();
    }
  }

  @Test
  void onlyTheMemberOfFormatVersion2Changes() throws Exception {
    settings();
    JsonObject before = json();
    before.addProperty("updateAndroidV2", "unreadable");
    before.addProperty("aMemberOfALaterBuild", 7);
    Files.writeString(settingsPath(), before.toString());

    assertThat(run(call("jar", jar))).isZero();

    JsonObject after = json();
    assertThat(after.remove("updateV2")).isNotNull();
    assertThat(after).isEqualTo(before);
  }

  @Test
  void aWriteThatFailsIsReported() throws Exception {
    byte[] before = settings();
    // the temporary file cannot be created
    Path tmp = toolTmpPath();
    Files.createDirectory(tmp);
    Files.createFile(tmp.resolve("x"));
    try {
      assertThat(run(call("jar", jar))).isEqualTo(1);
    } finally {
      Files.delete(tmp.resolve("x"));
      Files.delete(tmp);
    }

    assertThat(errors()).contains("the signature is not recorded");
    assertThat(printed()).doesNotContain("recorded in the settings");
    assertThat(settingsPath()).hasBinaryContent(before);
  }

  @Test
  void onlyTheBytesTheNodeHandsOutAreSigned() throws Exception {
    byte[] before = settings();
    for (String artifact : List.of("jar", "apk")) {
      boolean isJar = artifact.equals("jar");
      byte[] bytes = isJar ? jarWith("not the one") : zip("AndroidManifest.xml", "not it");
      Path other = file("other-" + artifact, bytes, MTIME);

      assertThat(run(call(artifact, other))).isEqualTo(1);
      assertThat(errors())
          .contains("not the one the node hands out, " + (isJar ? jar : apk))
          .contains("nothing was changed");
    }
    handOut(directory.resolve("missing"), apk);
    assertThat(run(call("jar", jar))).isEqualTo(1);
    assertThat(errors()).contains("not the one the node hands out");
    assertThat(settingsPath()).hasBinaryContent(before);

    handOut(jar, apk);
    assertThat(run(call("jar", file("copy.jar", FILE, MTIME)))).as("a copy").isZero();
  }

  @Test
  void aFileThatIsNoJarOrApkIsNotSigned() throws Exception {
    byte[] before = settings();
    byte[] text = "a release".getBytes(StandardCharsets.UTF_8);
    byte[] truncated = Arrays.copyOf(FILE, FILE.length - 10);
    byte[] noMain = zip("META-INF/MANIFEST.MF", "Manifest-Version: 1.0\r\n\r\n");
    for (byte[] content : List.of(text, truncated, noMain, APP)) {
      Files.write(jar, content);
      assertThat(run(call("jar", jar))).isEqualTo(1);
      assertThat(errors()).contains("not an intact jar of a node");
    }
    for (byte[] content : List.of(text, FILE)) {
      Files.write(apk, content);
      assertThat(run(call("apk", apk))).isEqualTo(1);
      assertThat(errors()).contains("not an intact apk");
    }
    assertThat(settingsPath()).hasBinaryContent(before);
  }

  @Test
  void aJarThatIsNotThatOfANodeIsNotSigned() throws Exception {
    byte[] before = settings();
    byte[] otherMain = zip(manifest("a.Main"), LOG4J, "a class");
    byte[] withoutDependencies = zip(manifest("im.redpanda.App"), "im/redpanda/App.class", "it");
    for (byte[] content : List.of(otherMain, withoutDependencies)) {
      Files.write(jar, content);

      assertThat(run(call("jar", jar))).isEqualTo(1);

      assertThat(errors()).contains("not an intact jar of a node with its dependencies");
    }
    assertThat(settingsPath()).hasBinaryContent(before);
  }

  /** Same length, sound directory and end: only reading the entries tells. */
  @Test
  void aDamagedJarOrApkIsNotSigned() throws Exception {
    byte[] before = settings();
    String content = "some content of an entry ".repeat(40_000);
    for (String artifact : List.of("jar", "apk")) {
      boolean isJar = artifact.equals("jar");
      Path file = isJar ? jar : apk;
      byte[] intact =
          isJar
              ? zip(manifest("im.redpanda.App"), LOG4J, "a class", "data", content)
              : zip("AndroidManifest.xml", "an app", "data", content);
      // one bit of an entry that is stored as it is: only its checksum differs
      byte[] flipped = stored(intact);
      flipped[indexOf(flipped, "some content")] ^= 1;
      // a stretch of compressed data overwritten
      byte[] zeroed = intact.clone();
      int data = indexOf(zeroed, "data") + "data".length();
      Arrays.fill(zeroed, data, data + 200, (byte) 0);
      for (byte[] damaged : List.of(flipped, zeroed)) {
        Files.write(file, damaged);

        assertThat(run(call(artifact, file))).isEqualTo(1);

        assertThat(errors()).contains("not an intact " + artifact);
      }
      Files.write(file, stored(intact));
      assertThat(run(call(artifact, file, "--timestamp", Long.toString(NOW)))).isZero();
      Files.write(settingsPath(), before);
    }
  }

  @Test
  void thePortIsHeldFromBeforeSigningUntilTheRecordIsWritten() throws Exception {
    settings();
    List<String> seen = new ArrayList<>();
    Clock signing = clock(() -> seen.add("signing: " + portState() + " " + printed().trim()));

    int exit =
        run(
            signing,
            (port, android, record) -> {
              seen.add("writing: " + portState());
              LocalSettings.writeUpdateRecord(port, android, record);
            },
            call("jar", jar));

    assertThat(exit).isZero();
    assertThat(seen)
        .containsExactly(
            "signing: held Keep the node stopped until this run has ended.\n"
                + "A node started meanwhile may run on another port with another identity:"
                + " restart it.",
            "writing: held");
    assertThat(portState()).isEqualTo("free");
  }

  /** The settings are read once the port is held, so a busy port is told first. */
  @Test
  void theSettingsAreReadAfterThePortIsTaken() throws Exception {
    try (ServerSocketChannel node = ServerSocketChannel.open()) {
      node.socket().bind(new InetSocketAddress(PORT));

      assertThat(run(call("jar", jar))).isEqualTo(1);

      assertThat(errors()).contains("port " + PORT + " is in use");
    }
  }

  @Test
  void successIsOnlyWhatIsReadBack() throws Exception {
    settings();

    assertThat(run(Clock.systemUTC(), (port, android, record) -> {}, call("jar", jar)))
        .isEqualTo(1);
    assertThat(errors()).contains("do not hold the new signature");
    assertThat(printed()).doesNotContain("recorded in the settings");

    UpdateTool.RecordWriter breaks =
        (port, android, record) -> Files.writeString(settingsPath(), "not json");
    assertThat(run(Clock.systemUTC(), breaks, call("jar", jar))).isEqualTo(1);
    assertThat(errors()).contains("cannot be read back");
    assertThat(printed()).doesNotContain("recorded in the settings");
  }

  @Test
  void theNodeHasToBeStopped() throws Exception {
    byte[] before = settings();
    try (ServerSocketChannel node = ServerSocketChannel.open()) {
      node.socket().bind(new InetSocketAddress(PORT));

      assertThat(run(call("jar", jar))).isEqualTo(1);

      assertThat(errors()).contains("port " + PORT + " is in use");
      assertThat(settingsPath()).hasBinaryContent(before);
    }
    assertThat(run(call("jar", jar))).isZero();
    assertThat(printed()).contains("Keep the node stopped");
    assertThat(portState()).isEqualTo("free"); // the tool has let it go
  }

  @Test
  void aFileWrittenToDuringTheRunIsNotSigned() throws Exception {
    byte[] before = settings();
    Clock writes =
        clock(
            () -> {
              try {
                Files.setLastModifiedTime(jar, FileTime.fromMillis(MTIME + 1));
              } catch (IOException e) {
                throw new UncheckedIOException(e);
              }
            });

    assertThat(run(writes, call("jar", jar))).isEqualTo(1);

    assertThat(errors()).contains("changed during this run");
    assertThat(settingsPath()).hasBinaryContent(before);
  }

  @Test
  void anUnexpectedFailureIsNamedByItsClassOnly() throws Exception {
    settings();
    Clock fails =
        clock(
            () -> {
              throw new IllegalStateException("words of a file");
            });

    assertThat(run(fails, call("jar", jar))).isEqualTo(1);

    assertThat(errors()).contains("error: IllegalStateException").doesNotContain("words of");
  }

  @Test
  void theSettingsKeepTheirPermissionsAndTheTemporaryFileOfTheNode() throws Exception {
    settings();
    Path nodeTmp = LocalSettings.tmpSettingsFile(PORT).toPath();
    Files.writeString(nodeTmp, "of the node");
    for (String permissions : List.of("rw-------", "rw-r-----", "r--------")) {
      Files.setPosixFilePermissions(settingsPath(), PosixFilePermissions.fromString(permissions));

      assertThat(run(call("jar", jar))).isZero();

      assertThat(Files.getPosixFilePermissions(settingsPath()))
          .isEqualTo(PosixFilePermissions.fromString(permissions));
    }
    assertThat(nodeTmp).hasContent("of the node");
    assertThat(toolTmpPath()).doesNotExist();
  }

  @Test
  void aSymbolicLinkIsNotReplaced() throws Exception {
    Path target = Files.write(directory.resolve("settings.json"), settings());
    Files.delete(settingsPath());
    Files.createSymbolicLink(settingsPath(), target);
    byte[] before = Files.readAllBytes(target);

    assertThat(run(call("jar", jar))).isEqualTo(1);

    assertThat(errors()).contains("symbolic link").contains("not recorded");
    assertThat(settingsPath()).isSymbolicLink();
    assertThat(target).hasBinaryContent(before);
  }

  /** Without options: the default port, and the jar a seed node in this directory hands out. */
  @Test
  void theDefaultsAreThoseOfTheNode() throws Exception {
    try (ServerSocketChannel free = ServerSocketChannel.open()) {
      free.socket().bind(new InetSocketAddress(Settings.DEFAULT_PORT));
    } catch (IOException e) {
      Assumptions.abort("the default port is in use on this machine");
    }
    Path node = Files.createDirectory(directory.resolve("node"));
    Path data = Files.createDirectory(node.resolve("data"));
    settings();
    Path settings = Files.copy(settingsPath(), data.resolve("localSettings59558.json"));
    Path built = Files.createDirectory(node.resolve("target")).resolve("redpanda.jar");
    write(built, FILE, MTIME);
    String[] call = {
      "sign", "--artifact", "jar", "--file", "target/redpanda.jar", "--keys", keys.toString()
    };

    assertThat(runProcess(node, UpdateTool.class, List.of(), call)).isZero();
    assertThat(Files.readString(settings)).contains("updateV2");

    write(node.resolve("redpanda.jar"), jarWith("the one that runs"), MTIME);
    assertThat(runProcess(node, UpdateTool.class, List.of(), call)).isEqualTo(1);
    assertThat(node.resolve("process.log"))
        .content()
        .contains("not the one the node hands out, redpanda.jar");
  }

  /**
   * The order of a release: {@code Updater} signs both files for commands 9-16, the tool adds
   * format v2 with the same timestamp, and a node that takes format v2 installs them.
   */
  @Test
  void whatUpdaterAndTheToolSignIsTakenByANodeOfFormatVersion2() throws Exception {
    Path signer = Files.createDirectory(directory.resolve("signer"));
    Path release = Files.createDirectory(signer.resolve("target")).resolve("redpanda.jar");
    byte[] newJar = jarWith("the new jar");
    byte[] newApk = zip("AndroidManifest.xml", "the new apk");
    write(release, newJar, UpdateV2Rig.TS - 1_000);
    Path built = signer.resolve("app-release.apk");
    write(built, newApk, UpdateV2Rig.TS - 1_000);
    runUpdater(signer);
    Path published = signer.resolve("android.apk");
    // Updater has written the apk anew; a later copy must not matter
    Files.setLastModifiedTime(published, FileTime.fromMillis(NOW));

    try (UpdateV2Rig rig = new UpdateV2Rig(directory.resolve("rig").toFile())) {
      UpdateV2Rig.Node a = rig.node("a", true);
      // the settings file of this class, not one of the rig's ports, which other forks use too
      Files.copy(signer.resolve("data/localSettings59558.json"), settingsPath());
      SuiteRegistry real = Protocol24Suites.registry();

      handOut(release, published);
      for (String[] call : List.of(call("jar", release), call("apk", published))) {
        assertThat(run(real, Clock.systemUTC(), call)).isZero();
      }

      LocalSettings signed = saved();
      long timestamp = UpdateV2Rig.TS - 1_000;
      assertThat(signed.getUpdateV2().getTimestamp()).isEqualTo(timestamp);
      assertThat(signed.getUpdateAndroidV2().getTimestamp()).isEqualTo(timestamp);
      assertThat(signed.getUpdateTimestamp()).isEqualTo(timestamp);
      assertThat(signed.getUpdateAndroidTimestamp()).isEqualTo(timestamp);
      assertThat(
              UpdateTransfer.verifiesOldSignature(timestamp, newJar, signed.getUpdateSignature()))
          .isTrue();
      assertThat(
              UpdateTransfer.verifiesOldSignature(
                  timestamp, newApk, signed.getUpdateAndroidSignature()))
          .isTrue();
      assertThat(verifies(real, Artifact.NODE_JAR, signed.getUpdateV2())).isTrue();
      assertThat(verifies(real, Artifact.APK, signed.getUpdateAndroidV2())).isTrue();

      a.context.setLocalSettings(signed);
      a.write(a.jar, newJar, timestamp);
      a.write(a.apk, newApk, timestamp);
      UpdateV2Rig.Node b = rig.receiver("b");
      UpdateV2Rig.Wire wire = UpdateV2Rig.Wire.between(a, b);
      b.receive(wire.atRight(), new byte[] {Command.UPDATE_REQUEST_TIMESTAMP});
      wire.toLeft();
      wire.toRight();
      wire.toLeft();
      wire.toRight();

      assertThat(b.install).hasBinaryContent(newJar);
      assertThat(b.apk).hasBinaryContent(newApk);
      assertThat(rig.awaitRestart()).isTrue();
    }
  }

  /** {@code Updater.main} in a directory of its own, as its paths are relative to it. */
  private void runUpdater(Path workingDirectory) throws Exception {
    Path key = workingDirectory.resolve("privateSigningKey.txt");
    Files.writeString(key, Base58.encode(updaterKey.exportWithPrivate()));
    int exit =
        runProcess(
            workingDirectory,
            Updater.class,
            List.of(
                "-Dredpanda.android.apk.source=app-release.apk",
                "-Dredpanda.update.apk.path=android.apk"));
    Path log = workingDirectory.resolve("process.log");
    assertThat(exit).isZero();
    assertThat(workingDirectory.resolve("data/localSettings59558.json"))
        .as(Files.readString(log))
        .exists();
  }

  /** A main class in a process of its own; its output goes to {@code process.log}. */
  private static int runProcess(Path directory, Class<?> main, List<String> vm, String... args)
      throws Exception {
    List<String> command = new ArrayList<>();
    command.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
    command.add("-cp");
    command.add(System.getProperty("java.class.path"));
    command.addAll(vm);
    command.add(main.getName());
    command.addAll(Arrays.asList(args));
    Path log = directory.resolve("process.log");
    Process process =
        new ProcessBuilder(command)
            .directory(directory.toFile())
            .redirectErrorStream(true)
            .redirectOutput(log.toFile())
            .start();
    if (!process.waitFor(60, TimeUnit.SECONDS)) {
      process.destroyForcibly().waitFor();
      throw new AssertionError("the process did not stop: " + Files.readString(log));
    }
    return process.exitValue();
  }

  private static boolean verifies(SuiteRegistry registry, Artifact artifact, UpdateRecord record)
      throws Exception {
    UpdateVerifier verifier =
        UpdateVerifier.of(
            registry,
            new TrustedRoot(
                RootProfile.of(
                    registry, TestRoots.TESTNET.profileId(), TestRoots.TESTNET.encodedPublicKeys()),
                1,
                new byte[1]));
    return verifier.verify(
        new UpdateStatement(
            artifact, record.getRootProfile(), record.getTimestamp(), record.getDigest()),
        record.getSignatureBlock());
  }

  private byte[] oldSignature(long timestamp, byte[] file) {
    return updaterKey.sign(
        ByteBuffer.allocate(8 + file.length).putLong(timestamp).put(file).array());
  }

  private static byte[] jarWith(String content) {
    return zip(manifest("im.redpanda.App"), LOG4J, "a class", "data", content);
  }

  private static String[] manifest(String mainClass) {
    return new String[] {
      "META-INF/MANIFEST.MF", "Manifest-Version: 1.0\r\nMain-Class: " + mainClass + "\r\n\r\n"
    };
  }

  private static byte[] zip(String[] first, String... more) {
    List<String> all = new ArrayList<>(Arrays.asList(first));
    all.addAll(Arrays.asList(more));
    return zip(all.toArray(String[]::new));
  }

  /** A zip file of names and contents in turn, the same bytes for the same arguments. */
  private static byte[] zip(String... namesAndContents) {
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (ZipOutputStream zip = new ZipOutputStream(bytes)) {
      for (int i = 0; i < namesAndContents.length; i += 2) {
        ZipEntry entry = new ZipEntry(namesAndContents[i]);
        entry.setTime(0);
        zip.putNextEntry(entry);
        zip.write(namesAndContents[i + 1].getBytes(StandardCharsets.UTF_8));
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return bytes.toByteArray();
  }

  /** The same entries, stored without compression. */
  private static byte[] stored(byte[] zipped) throws IOException {
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (ZipInputStream in = new ZipInputStream(new ByteArrayInputStream(zipped));
        ZipOutputStream zip = new ZipOutputStream(bytes)) {
      for (ZipEntry read = in.getNextEntry(); read != null; read = in.getNextEntry()) {
        byte[] content = in.readAllBytes();
        CRC32 crc = new CRC32();
        crc.update(content);
        ZipEntry entry = new ZipEntry(read.getName());
        entry.setTime(0);
        entry.setMethod(ZipEntry.STORED);
        entry.setSize(content.length);
        entry.setCrc(crc.getValue());
        zip.putNextEntry(entry);
        zip.write(content);
      }
    }
    return bytes.toByteArray();
  }

  private static int indexOf(byte[] bytes, String ascii) {
    int index = new String(bytes, StandardCharsets.ISO_8859_1).indexOf(ascii);
    assertThat(index).isNotNegative();
    return index;
  }

  private static int freePort() {
    for (int attempt = 0; attempt < 100; attempt++) {
      int port = ThreadLocalRandom.current().nextInt(30_000, 32_768);
      try (ServerSocketChannel free = ServerSocketChannel.open()) {
        free.socket().bind(new InetSocketAddress(port));
        return port;
      } catch (IOException e) {
        // in use, the next one
      }
    }
    throw new IllegalStateException("no free port");
  }

  private static String portState() {
    try (ServerSocketChannel other = ServerSocketChannel.open()) {
      other.socket().bind(new InetSocketAddress(PORT));
      return "free";
    } catch (IOException e) {
      return "held";
    }
  }

  private static void handOut(Path jar, Path apk) {
    System.setProperty(JAR_PATH, jar.toString());
    System.setProperty(APK_PATH, apk.toString());
  }

  private static void restore(String property, String value) {
    if (value == null) {
      System.clearProperty(property);
    } else {
      System.setProperty(property, value);
    }
  }

  /** The system clock, running {@code first} whenever it is asked. */
  private static Clock clock(Runnable first) {
    return new Clock() {
      @Override
      public ZoneId getZone() {
        return ZoneOffset.UTC;
      }

      @Override
      public Clock withZone(ZoneId zone) {
        return this;
      }

      @Override
      public Instant instant() {
        first.run();
        return Instant.now();
      }
    };
  }

  private static Path toolTmpPath() {
    return Path.of(settingsPath() + ".tool.tmp");
  }

  private static Path settingsPath() {
    return LocalSettings.settingsFile(PORT).toPath();
  }

  /** A fresh settings file without any signature; its bytes. */
  private byte[] settings() throws IOException {
    new LocalSettings().save(PORT);
    return Files.readAllBytes(settingsPath());
  }

  private static LocalSettings saved() throws IOException {
    return LocalSettings.read(PORT);
  }

  private static JsonObject json() throws IOException {
    return JsonParser.parseString(Files.readString(settingsPath())).getAsJsonObject();
  }

  private String[] call(String artifact, Path file, String... more) {
    List<String> args =
        new ArrayList<>(
            List.of(
                "sign",
                "--artifact",
                artifact,
                "--file",
                file.toString(),
                "--keys",
                keys.toString()));
    if (!Arrays.asList(more).contains("--port")) {
      args.addAll(List.of("--port", Integer.toString(PORT)));
    }
    args.addAll(Arrays.asList(more));
    return args.toArray(String[]::new);
  }

  private int run(String... args) {
    return run(Clock.systemUTC(), args);
  }

  private int run(Clock clock, String... args) {
    return run(registry, clock, args);
  }

  private int run(SuiteRegistry suites, Clock clock, String... args) {
    return run(suites, clock, LocalSettings::writeUpdateRecord, args);
  }

  private int run(Clock clock, UpdateTool.RecordWriter writer, String... args) {
    return run(registry, clock, writer, args);
  }

  private int run(
      SuiteRegistry suites, Clock clock, UpdateTool.RecordWriter writer, String... args) {
    out.reset();
    err.reset();
    int exit =
        UpdateTool.run(
            args,
            suites,
            new PrintStream(out, true, StandardCharsets.UTF_8),
            new PrintStream(err, true, StandardCharsets.UTF_8),
            clock,
            writer);
    printed.append(printed()).append(errors());
    return exit;
  }

  private String printed() {
    return out.toString(StandardCharsets.UTF_8);
  }

  private String errors() {
    return err.toString(StandardCharsets.UTF_8);
  }

  /** No twelve characters of a private key, as Base64 or hex. */
  private static void assertNoKeyIn(String text) {
    for (TestRoots.TestRoot root : List.of(TestRoots.TESTNET, TestRoots.PRODUCTION)) {
      for (var key : root.privateKeys().values()) {
        for (String encoded :
            List.of(
                Base64.getEncoder().encodeToString(key.bytes()),
                HexFormat.of().formatHex(key.bytes()))) {
          for (int i = 0; i + 12 <= encoded.length(); i += 4) {
            assertThat(text).doesNotContain(encoded.substring(i, i + 12));
          }
        }
      }
    }
  }

  private Path file(String name, byte[] content, long modified) throws IOException {
    Path file = directory.resolve(name);
    write(file, content, modified);
    return file;
  }

  private static void write(Path file, byte[] content, long modified) throws IOException {
    Files.write(file, content);
    Files.setLastModifiedTime(file, FileTime.fromMillis(modified));
  }

  private Path keyFile(TestRoots.TestRoot privateOf, TestRoots.TestRoot publicOf)
      throws IOException {
    return Files.writeString(
        directory.resolve("keys.json"),
        "{\"format\":\"redpanda-root-keys\",\"version\":1,\"rootProfile\":"
            + privateOf.profileId()
            + ",\"privateKeys\":["
            + quoted(privateOf.privateKeys().values().stream().map(k -> k.bytes()).toList())
            + "],\"publicKeys\":["
            + quoted(publicOf.encodedPublicKeys())
            + "]}");
  }

  private Path rootFile(TestRoots.TestRoot root) throws IOException {
    return Files.writeString(
        directory.resolve("root.json"),
        "{\"format\":\"redpanda-policy-root\",\"version\":1,\"rootProfile\":"
            + root.profileId()
            + ",\"minPolicyEpoch\":1,\"publicKeys\":["
            + quoted(root.encodedPublicKeys())
            + "]}");
  }

  private static String quoted(List<byte[]> values) {
    return String.join(
        ",",
        values.stream().map(v -> "\"" + Base64.getEncoder().encodeToString(v) + "\"").toList());
  }
}
