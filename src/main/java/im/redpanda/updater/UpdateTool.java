package im.redpanda.updater;

import im.redpanda.core.LocalSettings;
import im.redpanda.core.UpdateRecord;
import im.redpanda.crypto.policy.PolicySigning;
import im.redpanda.crypto.policy.UpdateSigning;
import im.redpanda.crypto.policy.UpdateStatement;
import im.redpanda.crypto.policy.UpdateStatement.Artifact;
import im.redpanda.crypto.suite.Protocol24Suites;
import im.redpanda.crypto.suite.SuiteRegistry;
import im.redpanda.ops.Settings;
import im.redpanda.updater.PolicyToolFiles.Failure;
import java.io.IOException;
import java.io.InputStream;
import java.io.PrintStream;
import java.net.InetSocketAddress;
import java.nio.channels.ServerSocketChannel;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.time.Clock;
import java.util.Arrays;
import java.util.Collections;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.jar.Manifest;
import java.util.zip.CRC32;
import java.util.zip.ZipEntry;
import java.util.zip.ZipException;
import java.util.zip.ZipFile;

/**
 * Command line tool of the operator: signs a jar or apk in update format v2 with root keys from a
 * file and records the signature in the settings of the node that hands the file out. It generates
 * no keys and never prints one; no message repeats the content of a file or the value of an option.
 *
 * <p>The key file and the root file are those of {@link PolicyTool}. The settings are {@code
 * data/localSettings<port>.json} below the working directory; only the v2 member of the artifact
 * changes. The file has to be an intact jar or apk with the bytes the node hands out. The port of
 * the node has to be free, and the tool holds it until the record is read back, as the node must
 * not run meanwhile; one that is started all the same may take another port, and with it other
 * settings and another identity, until it is started again. Exit codes: 0 done, 1 refused or
 * failed, 2 wrong call.
 */
public final class UpdateTool {

  private static final int DEFAULT_PORT = 59558;

  /** A class of a dependency: a jar without its dependencies does not start. */
  private static final String DEPENDENCY_CLASS = "org/apache/logging/log4j/LogManager.class";

  private static final int DONE = 0;
  private static final int FAILED = 1;
  private static final int WRONG_CALL = 2;

  private static final String USAGE =
      """
      usage: UpdateTool sign --artifact jar|apk --file <file> --keys <file>
                 [--root <root file>] [--port <port>] [--timestamp <Unix milliseconds>]
      Run it in the directory of the node that hands the file out, while that node is stopped. The
      signature goes into data/localSettings<port>.json (port 59558 unless --port is given). The
      file has to be the one the node hands out, or a copy of it.
        --root       the keys must be those of this root
        --timestamp  else that of the signature of commands 9-16 if it is of this file, else the
                     modification time of the file
      No private key is ever printed.""";

  private final SuiteRegistry registry;
  private final PrintStream out;
  private final PrintStream err;
  private final Clock clock;
  private final RecordWriter writer;

  private UpdateTool(
      SuiteRegistry registry, PrintStream out, PrintStream err, Clock clock, RecordWriter writer) {
    this.registry = registry;
    this.out = out;
    this.err = err;
    this.clock = clock;
    this.writer = writer;
  }

  /** Writes a record into the settings file; a test stands in for a write that goes wrong. */
  interface RecordWriter {
    void write(int port, boolean android, UpdateRecord record) throws IOException;
  }

  public static void main(String[] args) {
    System.exit(run(args, Protocol24Suites.registry(), System.out, System.err, Clock.systemUTC()));
  }

  /** A call of {@code sign}; {@code timestamp} is empty unless given. */
  private record Call(
      Artifact artifact,
      String file,
      String keys,
      Optional<String> root,
      int port,
      Optional<Long> timestamp) {}

  static int run(
      String[] args, SuiteRegistry registry, PrintStream out, PrintStream err, Clock clock) {
    return run(args, registry, out, err, clock, LocalSettings::writeUpdateRecord);
  }

  static int run(
      String[] args,
      SuiteRegistry registry,
      PrintStream out,
      PrintStream err,
      Clock clock,
      RecordWriter writer) {
    Optional<Call> call = call(args);
    if (call.isEmpty()) {
      err.println(USAGE);
      return WRONG_CALL;
    }
    try {
      new UpdateTool(registry, out, err, clock, writer).sign(call.get());
      return DONE;
    } catch (Failure | IllegalArgumentException e) {
      err.println("error: " + e.getMessage());
    } catch (RuntimeException e) {
      // only the class: what an unexpected message quotes is unknown
      err.println("error: " + e.getClass().getSimpleName());
    }
    return FAILED;
  }

  private static Optional<Call> call(String[] args) {
    Map<String, String> options = OperatorInput.options(args, Set.of()).orElse(Map.of());
    if (args.length == 0
        || !args[0].equals("sign")
        || !options.keySet().containsAll(Set.of("--artifact", "--file", "--keys"))
        || !Set.of("--artifact", "--file", "--keys", "--root", "--port", "--timestamp")
            .containsAll(options.keySet())) {
      return Optional.empty();
    }
    Artifact artifact =
        switch (options.get("--artifact")) {
          case "jar" -> Artifact.NODE_JAR;
          case "apk" -> Artifact.APK;
          default -> null;
        };
    try {
      int port =
          options.containsKey("--port") ? Integer.parseInt(options.get("--port")) : DEFAULT_PORT;
      Optional<Long> timestamp = Optional.ofNullable(options.get("--timestamp")).map(Long::valueOf);
      if (artifact == null || port < 1 || port > 0xFFFF) {
        return Optional.empty();
      }
      return Optional.of(
          new Call(
              artifact,
              options.get("--file"),
              options.get("--keys"),
              Optional.ofNullable(options.get("--root")),
              port,
              timestamp));
    } catch (NumberFormatException e) {
      return Optional.empty();
    }
  }

  private void sign(Call call) throws Failure {
    Path file = sizedFile(call.file());
    Stamp before = stamp(file);
    PolicySigning.RootKeys keys = OperatorInput.keys(call.keys(), err);
    if (call.root().isPresent()) {
      OperatorInput.requireKeysOfRoot(keys, OperatorInput.root("--root", call.root().get()).keys());
    }
    // held until the record is read back: meanwhile no node can run on this port
    try (ServerSocketChannel held = ServerSocketChannel.open()) {
      bind(held, call.port());
      out.println("Keep the node stopped until this run has ended.");
      out.println(
          "A node started meanwhile may run on another port with another identity: restart it.");
      signAndRecord(call, file, before, keys);
    } catch (IOException e) {
      throw new Failure("cannot use port " + call.port());
    }
  }

  private void signAndRecord(Call call, Path file, Stamp before, PolicySigning.RootKeys keys)
      throws Failure {
    LocalSettings settings = settings(call.port());
    byte[] data = PolicyToolFiles.read("--file", call.file());

    boolean jar = call.artifact() == Artifact.NODE_JAR;
    requireContent(file, jar);
    requireHandedOut(jar, call.port(), data);
    long oldTimestamp = jar ? settings.getUpdateTimestamp() : settings.getUpdateAndroidTimestamp();
    byte[] oldSignature =
        jar ? settings.getUpdateSignature() : settings.getUpdateAndroidSignature();
    boolean oldBelongs =
        oldSignature != null
            && UpdateTransfer.verifiesOldSignature(oldTimestamp, data, oldSignature);
    long timestamp;
    String source;
    if (call.timestamp().isPresent()) {
      timestamp = call.timestamp().get();
      source = "given with --timestamp";
    } else if (oldBelongs) {
      timestamp = oldTimestamp;
      source = "that of the signature of commands 9-16";
    } else {
      timestamp = before.modified();
      source = "the modification time of the file";
    }
    requireInRange(timestamp);

    UpdateSigning.Signed signed =
        UpdateSigning.sign(registry, call.artifact(), timestamp, data, keys);
    byte[] digest = signed.statement().digest();
    UpdateRecord recorded = credible(jar ? settings.getUpdateV2() : settings.getUpdateAndroidV2());
    boolean sameAsRecorded = recorded != null && Arrays.equals(digest, recorded.getDigest());
    long ofThisFile =
        Math.max(oldBelongs ? oldTimestamp : 0, sameAsRecorded ? recorded.getTimestamp() : 0);
    if (timestamp < ofThisFile) {
      throw new Failure(
          "this file is already signed with the later timestamp "
              + ofThisFile
              + "; it needs a timestamp not below that one (see --timestamp)");
    }
    long newest = Math.max(oldTimestamp, recorded == null ? oldTimestamp : recorded.getTimestamp());
    // the same file may be signed again with the same timestamp, anything else only above it
    if (timestamp < newest
        || (timestamp == oldTimestamp && !oldBelongs)
        || (recorded != null && timestamp == recorded.getTimestamp() && !sameAsRecorded)) {
      throw new Failure(
          "the settings hold a signature of another file with this timestamp or a later one;"
              + " an update needs a newer timestamp (see --timestamp)");
    }

    if (!stamp(file).equals(before)) {
      throw new Failure("the file given with --file changed during this run; nothing was changed");
    }
    record(
        call.port(),
        call.artifact(),
        new UpdateRecord(keys.rootProfile(), timestamp, digest, signed.signatureBlock()));
    out.println(
        "signed the "
            + (jar ? "jar" : "apk")
            + " of "
            + data.length
            + " bytes for root profile "
            + keys.rootProfile());
    out.println("timestamp " + timestamp + ", " + source);
    out.println("recorded in the settings of the node");
    if (oldSignature != null && !(oldBelongs && timestamp == oldTimestamp)) {
      out.println(
          "warning: the signature of commands 9-16 "
              + (oldBelongs ? "has another timestamp, " + oldTimestamp : "is not of this file"));
    }
  }

  /**
   * The record, or null if its timestamp is more than a day ahead: the node does not count such a
   * record either, and no timestamp the tool accepts would be above it.
   */
  private UpdateRecord credible(UpdateRecord record) {
    return record != null
            && record.getTimestamp() > clock.millis() + UpdateTransfer.MAX_FUTURE_SKEW_MS
        ? null
        : record;
  }

  /** Size and modification time: what tells that a file was written to. */
  private record Stamp(long size, long modified) {}

  private static Stamp stamp(Path file) throws Failure {
    try {
      return new Stamp(Files.size(file), Files.getLastModifiedTime(file).toMillis());
    } catch (IOException e) {
      throw new Failure("cannot read the file given with --file");
    }
  }

  /** Binds the port as the node does: a running one would overwrite the settings. */
  private static void bind(ServerSocketChannel channel, int port) throws Failure {
    try {
      channel.socket().bind(new InetSocketAddress(port));
    } catch (IOException e) {
      throw new Failure("port " + port + " is in use: stop the node first; nothing was changed");
    }
  }

  /** A damaged, incomplete or mistaken file must not be handed out to other nodes. */
  private static void requireContent(Path file, boolean jar) throws Failure {
    try (ZipFile zip = new ZipFile(file.toFile())) {
      requireIntact(zip);
      if (jar ? isNodeJar(zip) : zip.getEntry("AndroidManifest.xml") != null) {
        return;
      }
    } catch (IOException e) {
      // not a zip file at all, a truncated one or a damaged one
    }
    throw new Failure(
        "the file given with --file is not "
            + (jar ? "an intact jar of a node with its dependencies" : "an intact apk")
            + "; nothing was changed");
  }

  /** Reads every entry to its end and compares it with its checksum. */
  private static void requireIntact(ZipFile zip) throws IOException {
    byte[] buffer = new byte[64 * 1024];
    for (ZipEntry entry : Collections.list(zip.entries())) {
      CRC32 crc = new CRC32();
      try (InputStream in = zip.getInputStream(entry)) {
        for (int read = in.read(buffer); read >= 0; read = in.read(buffer)) {
          crc.update(buffer, 0, read);
        }
      }
      if (crc.getValue() != entry.getCrc()) {
        throw new ZipException("an entry does not match its checksum");
      }
    }
  }

  private static boolean isNodeJar(ZipFile zip) throws IOException {
    ZipEntry manifest = zip.getEntry("META-INF/MANIFEST.MF");
    if (manifest == null || zip.getEntry(DEPENDENCY_CLASS) == null) {
      return false;
    }
    try (InputStream in = zip.getInputStream(manifest)) {
      return "im.redpanda.App".equals(new Manifest(in).getMainAttributes().getValue("Main-Class"));
    }
  }

  /** The record is only offered if it is of the very file the node hands out. */
  private static void requireHandedOut(boolean jar, int port, byte[] data) throws Failure {
    Path served =
        jar
            ? UpdateTransfer.updateJarPath(Settings.isSeedSetup(port))
            : UpdateTransfer.updateApkPath();
    boolean same;
    try {
      same = Files.size(served) == data.length && Arrays.equals(Files.readAllBytes(served), data);
    } catch (IOException e) {
      same = false;
    }
    if (!same) {
      throw new Failure(
          "the file given with --file is not the one the node hands out, "
              + served
              + "; put it there first; nothing was changed");
    }
  }

  /** The file, refused for its size before any of it is read. */
  private static Path sizedFile(String name) throws Failure {
    try {
      Path file = Path.of(name);
      // reading a pipe would never return
      if (!Files.isRegularFile(file)) {
        throw new Failure("the file given with --file is not a readable regular file");
      }
      UpdateStatement.checkFileLength(Files.size(file));
      return file;
    } catch (InvalidPathException | IOException e) {
      throw new Failure("cannot read the file given with --file");
    }
  }

  /** The settings as they are: a missing or unreadable file is never replaced by a new one. */
  private static LocalSettings settings(int port) throws Failure {
    try {
      return LocalSettings.read(port);
    } catch (IOException | RuntimeException e) {
      throw new Failure(
          "cannot read data/localSettings<port>.json below the working directory; run this in the"
              + " directory of a node that has run before; nothing was changed");
    }
  }

  private void requireInRange(long timestamp) throws Failure {
    if (timestamp <= Updater.MIN_UPDATE_TIMESTAMP_MS) {
      throw new Failure(
          "the timestamp has to be above the minimum of this build, "
              + Updater.MIN_UPDATE_TIMESTAMP_MS);
    }
    if (timestamp > clock.millis() + UpdateTransfer.MAX_FUTURE_SKEW_MS) {
      throw new Failure("the timestamp is more than a day ahead of the clock of this machine");
    }
  }

  /** Writes the record and reads it back: success is only what a node will find. */
  private void record(int port, Artifact artifact, UpdateRecord record) throws Failure {
    boolean jar = artifact == Artifact.NODE_JAR;
    try {
      writer.write(port, artifact == Artifact.APK, record);
    } catch (IOException e) {
      throw new Failure(
          "cannot write the settings of the node ("
              + reason(e)
              + "); the signature is not recorded");
    }
    UpdateRecord found;
    try {
      LocalSettings saved = LocalSettings.read(port);
      found = jar ? saved.getUpdateV2() : saved.getUpdateAndroidV2();
    } catch (IOException | RuntimeException e) {
      throw new Failure("the settings were written but cannot be read back; check them");
    }
    if (found == null || !Arrays.equals(found.getSignatureBlock(), record.getSignatureBlock())) {
      throw new Failure("the settings do not hold the new signature after writing them");
    }
  }

  /** Why the write failed, without repeating a path or a content. */
  private static String reason(IOException e) {
    return e.getClass() == IOException.class ? e.getMessage() : e.getClass().getSimpleName();
  }
}
