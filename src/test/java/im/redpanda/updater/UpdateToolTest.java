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
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.PrintStream;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The signing tool for updates in format v2. TEST ROOTS AND TEST KEYS ONLY. */
class UpdateToolTest {

  private static final int PORT = 48_711;
  private static final long NOW = System.currentTimeMillis();

  /** The modification time of the files: recent. */
  private static final long MTIME = NOW - 10_000;

  private static final byte[] FILE = "a release".getBytes(StandardCharsets.UTF_8);

  @TempDir Path directory;

  private final SuiteRegistry registry = new CountingRootRegistry(true).registry;
  private final NodeId updaterKey = new NodeId();
  private final ByteArrayOutputStream out = new ByteArrayOutputStream();
  private final ByteArrayOutputStream err = new ByteArrayOutputStream();
  private final StringBuilder printed = new StringBuilder();
  private Path jar;
  private Path apk;
  private Path keys;

  @BeforeEach
  void setUp() throws IOException {
    Updater.setPublicUpdaterKeyForTests(updaterKey);
    new File(Settings.SAVE_DIR).mkdirs();
    jar = file("redpanda.jar", FILE, MTIME);
    apk = file("android.apk", FILE, MTIME);
    keys = keyFile(TestRoots.TESTNET, TestRoots.TESTNET);
  }

  @AfterEach
  void tearDown() throws IOException {
    Updater.resetPublicUpdaterKeyForTests();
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
    assertThat(errors()).contains("not a redpanda-root-keys file").doesNotContain("a release");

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
    assertThat(run(call("apk", apk))).isZero();
    assertThat(printed()).contains("the modification time of the file");

    assertThat(saved().getUpdateV2().getTimestamp()).isEqualTo(MTIME - 5_000);
    assertThat(saved().getUpdateAndroidV2().getTimestamp()).isEqualTo(MTIME);

    assertThat(run(call("jar", jar, "--timestamp", Long.toString(NOW)))).isZero();
    assertThat(saved().getUpdateV2().getTimestamp()).isEqualTo(NOW);
  }

  @Test
  void theRecordVerifiesForItsArtifactOnly() throws Exception {
    settings();

    assertThat(run(call("apk", apk))).isZero();

    UpdateRecord record = saved().getUpdateAndroidV2();
    assertThat(record.getRootProfile()).isEqualTo(TestRoots.TESTNET.profileId());
    assertThat(record.getDigest()).isEqualTo(MessageDigest.getInstance("SHA-512").digest(FILE));
    assertThat(verifies(registry, Artifact.APK, record)).isTrue();
    assertThat(verifies(registry, Artifact.NODE_JAR, record)).isFalse();
    assertThat(saved().getUpdateV2()).isNull();
  }

  @Test
  void anotherFileNeedsANewerTimestampThanTheRecordOfFormatVersion2() throws Exception {
    settings();
    assertThat(run(call("jar", jar))).isZero();
    byte[] before = Files.readAllBytes(settingsPath());
    Path other = file("other.jar", new byte[] {7}, MTIME);

    for (long timestamp : new long[] {MTIME - 1, MTIME}) {
      assertThat(run(call("jar", other, "--timestamp", Long.toString(timestamp)))).isEqualTo(1);
      assertThat(errors()).contains("needs a newer timestamp");
    }
    // nor does the same file go back
    assertThat(run(call("jar", jar, "--timestamp", Long.toString(MTIME - 1)))).isEqualTo(1);
    assertThat(settingsPath()).hasBinaryContent(before);

    assertThat(run(call("jar", jar))).as("the same file again").isZero();
    assertThat(run(call("jar", other, "--timestamp", Long.toString(MTIME + 1)))).isZero();
    assertThat(saved().getUpdateV2().getTimestamp()).isEqualTo(MTIME + 1);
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

      for (long timestamp : new long[] {MTIME - 1, MTIME}) {
        assertThat(run(call(name, jar, "--timestamp", Long.toString(timestamp)))).isEqualTo(1);
        assertThat(errors()).contains("needs a newer timestamp");
      }
      assertThat(settingsPath()).hasBinaryContent(before);
      assertThat(run(call(name, jar, "--timestamp", Long.toString(MTIME + 1)))).isZero();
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
    Path tmp = LocalSettings.tmpSettingsFile(PORT).toPath();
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

  /**
   * The order of a release: {@code Updater} signs both files for commands 9-16, the tool adds
   * format v2 with the same timestamp, and a node that takes format v2 installs them.
   */
  @Test
  void whatUpdaterAndTheToolSignIsTakenByANodeOfFormatVersion2() throws Exception {
    Path signer = Files.createDirectory(directory.resolve("signer"));
    Path release = Files.createDirectory(signer.resolve("target")).resolve("redpanda.jar");
    write(release, UpdateV2Rig.NEW_JAR, UpdateV2Rig.TS - 1_000);
    Path built = signer.resolve("app-release.apk");
    write(built, UpdateV2Rig.NEW_APK, UpdateV2Rig.TS - 1_000);
    runUpdater(signer);
    Path published = signer.resolve("android.apk");
    // Updater has written the apk anew; a later copy must not matter
    Files.setLastModifiedTime(published, FileTime.fromMillis(NOW));

    try (UpdateV2Rig rig = new UpdateV2Rig(directory.resolve("rig").toFile())) {
      UpdateV2Rig.Node a = rig.node("a", true);
      // the settings file of this class, not one of the rig's ports, which other forks use too
      Files.copy(signer.resolve("data/localSettings59558.json"), settingsPath());
      SuiteRegistry real = Protocol24Suites.registry();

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
              UpdateTransfer.verifiesOldSignature(
                  timestamp, UpdateV2Rig.NEW_JAR, signed.getUpdateSignature()))
          .isTrue();
      assertThat(
              UpdateTransfer.verifiesOldSignature(
                  timestamp, UpdateV2Rig.NEW_APK, signed.getUpdateAndroidSignature()))
          .isTrue();
      assertThat(verifies(real, Artifact.NODE_JAR, signed.getUpdateV2())).isTrue();
      assertThat(verifies(real, Artifact.APK, signed.getUpdateAndroidV2())).isTrue();

      a.context.setLocalSettings(signed);
      a.write(a.jar, UpdateV2Rig.NEW_JAR, timestamp);
      a.write(a.apk, UpdateV2Rig.NEW_APK, timestamp);
      UpdateV2Rig.Node b = rig.receiver("b");
      UpdateV2Rig.Wire wire = UpdateV2Rig.Wire.between(a, b);
      b.receive(wire.atRight(), new byte[] {Command.UPDATE_REQUEST_TIMESTAMP});
      wire.toLeft();
      wire.toRight();
      wire.toLeft();
      wire.toRight();

      assertThat(b.install).hasBinaryContent(UpdateV2Rig.NEW_JAR);
      assertThat(b.apk).hasBinaryContent(UpdateV2Rig.NEW_APK);
      assertThat(rig.awaitRestart()).isTrue();
    }
  }

  /** {@code Updater.main} in a directory of its own, as its paths are relative to it. */
  private void runUpdater(Path workingDirectory) throws Exception {
    Path key = workingDirectory.resolve("privateSigningKey.txt");
    Files.writeString(key, Base58.encode(updaterKey.exportWithPrivate()));
    Path log = workingDirectory.resolve("updater.log");
    Process process =
        new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp",
                System.getProperty("java.class.path"),
                "-Dredpanda.android.apk.source=app-release.apk",
                "-Dredpanda.update.apk.path=android.apk",
                Updater.class.getName())
            .directory(workingDirectory.toFile())
            .redirectErrorStream(true)
            .redirectOutput(log.toFile())
            .start();
    if (!process.waitFor(60, TimeUnit.SECONDS)) {
      process.destroyForcibly().waitFor();
      throw new AssertionError("Updater did not stop: " + Files.readString(log));
    }
    assertThat(process.exitValue()).isZero();
    assertThat(workingDirectory.resolve("data/localSettings59558.json"))
        .as(Files.readString(log))
        .exists();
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
    out.reset();
    err.reset();
    int exit =
        UpdateTool.run(
            args,
            suites,
            new PrintStream(out, true, StandardCharsets.UTF_8),
            new PrintStream(err, true, StandardCharsets.UTF_8),
            clock);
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
