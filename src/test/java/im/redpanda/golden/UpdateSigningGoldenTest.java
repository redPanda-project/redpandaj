package im.redpanda.golden;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.LocalSettings;
import java.io.File;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.FileTime;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

/**
 * The signing side of updates: {@code Updater.main} — the step of the release build that signs the
 * jar ({@code insertNewUpdate}) and the apk ({@code insertNewAndroidUpdate}) with the update key
 * and records timestamp and signature in the uploader's settings, from which the node serves them
 * to its peers.
 *
 * <p>Pinned: the key file format (Base58 of the 128-byte private export, CR and LF anywhere are
 * ignored), the signed bytes ({@code [8 timestamp BE][file]}, timestamp = the file's modification
 * time in milliseconds), the stored timestamp and signature (Ed25519 is deterministic, so the
 * signature bytes are golden values too), the published apk, and how a key file in the wrong format
 * is refused today.
 *
 * <p>{@code insertNewUpdate} reads {@code target/redpanda.jar} and both methods write {@code
 * data/localSettings59558.json} relative to the working directory, so the signing step runs as
 * production runs it — {@code Updater.main} in a JVM of its own, with a temporary directory as
 * working directory, the key file named by {@code -Dredpanda.updater.signing.key.path} and the apk
 * by {@code -Dredpanda.android.apk.source}. That also keeps its {@code System.out} chatter and any
 * exit out of the test JVM. The settings it wrote are read back through {@code LocalSettings.load}
 * (the file is copied to a port of this test's own and removed afterwards).
 *
 * <p>Production API used: {@code im.redpanda.updater.Updater.main(String[])} (by class name, in the
 * child JVM), the system properties {@code redpanda.updater.signing.key.path}, {@code
 * redpanda.android.apk.source}, {@code redpanda.hashcash.skip}, {@code LocalSettings.load /
 * settingsFile / tmpSettingsFile / getUpdateTimestamp / getUpdateSignature /
 * getUpdateAndroidTimestamp / getUpdateAndroidSignature}.
 */
class UpdateSigningGoldenTest {

  @RegisterExtension static final GoldenFile GOLDEN = GoldenFile.open("update-signing");

  private static final String SIGNER = "update-signer";

  /** The port {@code Updater} keeps the uploader's settings under. */
  private static final int UPLOADER_PORT = 59558;

  /** Where this test reads the copied settings back; nothing else uses it. */
  private static final int READ_BACK_PORT = 49825;

  /** 2026-08-01T00:00:00Z and 2026-08-02T00:00:00Z: the files' modification times. */
  private static final long JAR_TIMESTAMP = 1785542400000L;

  private static final long APK_TIMESTAMP = 1785628800000L;

  private static final byte[] JAR = Fixtures.counting(0x50, 4096);
  private static final byte[] APK = Fixtures.counting(0x0A, 3000);

  @TempDir Path directory;

  private record Run(int exitCode, String output, Path workingDirectory) {

    Path settingsFile() {
      return workingDirectory.resolve(
          LocalSettings.settingsFile(UPLOADER_PORT).getPath().replaceFirst("^/+", ""));
    }
  }

  /** Runs {@code Updater.main} with {@code workingDirectory} as working directory. */
  private static Run runUpdaterMain(Path workingDirectory, Path keyFile, Path apkSource)
      throws Exception {
    List<String> command = new ArrayList<>();
    command.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
    command.add("-cp");
    command.add(System.getProperty("java.class.path"));
    command.add("-Dredpanda.updater.signing.key.path=" + keyFile);
    command.add("-Dredpanda.android.apk.source=" + apkSource);
    command.add("-Dredpanda.hashcash.skip=true"); // the uploader settings get a fresh identity
    command.add("im.redpanda.updater.Updater");
    Path log = Files.createTempFile(workingDirectory.getParent(), "updater-main", ".log");
    Process process =
        new ProcessBuilder(command)
            .directory(workingDirectory.toFile())
            .redirectErrorStream(true)
            .redirectOutput(log.toFile())
            .start();
    if (!process.waitFor(120, TimeUnit.SECONDS)) {
      process.destroyForcibly();
      throw new AssertionError("Updater.main did not finish: " + Files.readString(log));
    }
    return new Run(process.exitValue(), Files.readString(log), workingDirectory);
  }

  /** Reads the settings {@code Updater} wrote in the child's working directory. */
  private static LocalSettings readBack(Run run) throws Exception {
    File target = LocalSettings.settingsFile(READ_BACK_PORT);
    Files.createDirectories(target.toPath().toAbsolutePath().getParent());
    Files.copy(run.settingsFile(), target.toPath(), StandardCopyOption.REPLACE_EXISTING);
    try {
      return LocalSettings.load(READ_BACK_PORT);
    } finally {
      Files.deleteIfExists(target.toPath());
      Files.deleteIfExists(LocalSettings.tmpSettingsFile(READ_BACK_PORT).toPath());
    }
  }

  private static byte[] timestampThenFile(long timestamp, byte[] file) {
    return ByteBuffer.allocate(8 + file.length).putLong(timestamp).put(file).array();
  }

  /** A working directory with {@code target/redpanda.jar} and the apk build output. */
  private Path workingDirectory(String name) throws Exception {
    Path workingDirectory = Files.createDirectories(directory.resolve(name));
    Path jar = Files.createDirectories(workingDirectory.resolve("target")).resolve("redpanda.jar");
    Files.write(jar, JAR);
    Files.setLastModifiedTime(jar, FileTime.fromMillis(JAR_TIMESTAMP));
    Path apk = workingDirectory.resolve("app-release.apk");
    Files.write(apk, APK);
    Files.setLastModifiedTime(apk, FileTime.fromMillis(APK_TIMESTAMP));
    return workingDirectory;
  }

  @Test
  void theReleaseStepSignsTimestampThenFileAndRecordsBoth() throws Exception {
    Path workingDirectory = workingDirectory("valid");
    // Base58 of the 128-byte private export; line breaks of either kind anywhere are ignored
    String base58 = Reference.base58(Fixtures.privateExport(SIGNER));
    String keyFileContent = base58.substring(0, 40) + "\r\n" + base58.substring(40) + "\n";
    // NB: "key-file.base58" pins the encoding this test computes itself (Reference.base58), not
    // bytes the node produced; the node is held to it by the release step below, which must read
    // this key file and sign with exactly this key
    GOLDEN.text("key-file.base58", base58);
    Path keyFile = directory.resolve("privateSigningKey.txt");
    Files.writeString(keyFile, keyFileContent, StandardCharsets.US_ASCII);

    Run run =
        runUpdaterMain(workingDirectory, keyFile, workingDirectory.resolve("app-release.apk"));

    assertThat(run.exitCode()).as(run.output()).isZero();
    LocalSettings settings = readBack(run);

    byte[] jarSignature = settings.getUpdateSignature();
    assertThat(settings.getUpdateTimestamp()).as(run.output()).isEqualTo(JAR_TIMESTAMP);
    assertThat(jarSignature)
        .isEqualTo(
            Reference.ed25519Sign(Fixtures.seed(SIGNER), timestampThenFile(JAR_TIMESTAMP, JAR)));
    assertThat(
            Reference.ed25519Verify(
                Fixtures.verifyKey(SIGNER), timestampThenFile(JAR_TIMESTAMP, JAR), jarSignature))
        .isTrue();
    GOLDEN.bytes("jar.signature", jarSignature);

    byte[] apkSignature = settings.getUpdateAndroidSignature();
    assertThat(settings.getUpdateAndroidTimestamp()).isEqualTo(APK_TIMESTAMP);
    assertThat(
            Reference.ed25519Verify(
                Fixtures.verifyKey(SIGNER), timestampThenFile(APK_TIMESTAMP, APK), apkSignature))
        .isTrue();
    GOLDEN.bytes("apk.signature", apkSignature);
    // the signed apk is published as the file the node serves, the build output moved away
    assertThat(Files.readAllBytes(workingDirectory.resolve("android.apk"))).isEqualTo(APK);
    assertThat(workingDirectory.resolve("app-release.apk")).doesNotExist();
  }

  /**
   * A key file that is not Base58 is reported and nothing is signed (the process ends normally); a
   * Base58 key of the wrong length (the 64-byte public export) is not caught and ends the process
   * with an exception. Either way no settings are written and the apk stays where it is.
   */
  @Test
  void aKeyFileInTheWrongFormatSignsNothing() throws Exception {
    String[][] keyFiles = {
      {"hex", Fixtures.hex(Fixtures.privateExport(SIGNER)), "0"},
      {"public-export", Reference.base58(Fixtures.publicExport(SIGNER)), "1"},
    };
    for (String[] keyFile : keyFiles) {
      Path workingDirectory = workingDirectory("wrong-" + keyFile[0]);
      Path keyPath = directory.resolve(keyFile[0] + ".txt");
      Files.writeString(keyPath, keyFile[1], StandardCharsets.US_ASCII);

      Run run =
          runUpdaterMain(workingDirectory, keyPath, workingDirectory.resolve("app-release.apk"));

      assertThat(run.exitCode())
          .as(keyFile[0] + ": " + run.output())
          .isEqualTo(Integer.parseInt(keyFile[2]));
      assertThat(run.settingsFile()).as(keyFile[0]).doesNotExist();
      assertThat(workingDirectory.resolve("android.apk")).as(keyFile[0]).doesNotExist();
      assertThat(workingDirectory.resolve("app-release.apk")).as(keyFile[0]).exists();
    }
  }
}
