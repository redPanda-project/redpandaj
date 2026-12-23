package im.redpanda.updater;

import im.redpanda.core.LocalSettings;
import im.redpanda.core.UpdateRecord;
import im.redpanda.crypto.policy.PolicySigning;
import im.redpanda.crypto.policy.UpdateSigning;
import im.redpanda.crypto.policy.UpdateStatement;
import im.redpanda.crypto.policy.UpdateStatement.Artifact;
import im.redpanda.crypto.suite.Protocol24Suites;
import im.redpanda.crypto.suite.SuiteRegistry;
import im.redpanda.updater.PolicyToolFiles.Failure;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.time.Clock;
import java.util.Arrays;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Command line tool of the operator: signs a jar or apk in update format v2 with root keys from a
 * file and records the signature in the settings of the node that hands the file out. It generates
 * no keys and never prints one; no message repeats the content of a file or the value of an option.
 *
 * <p>The key file and the root file are those of {@link PolicyTool}. The settings are {@code
 * data/localSettings<port>.json} below the working directory; only the v2 member of the artifact
 * changes. The node must not run meanwhile. Exit codes: 0 done, 1 refused or failed, 2 wrong call.
 */
public final class UpdateTool {

  private static final int DEFAULT_PORT = 59558;

  private static final int DONE = 0;
  private static final int FAILED = 1;
  private static final int WRONG_CALL = 2;

  private static final String USAGE =
      """
      usage: UpdateTool sign --artifact jar|apk --file <file> --keys <file>
                 [--root <root file>] [--port <port>] [--timestamp <Unix milliseconds>]
      Run it in the directory of the node that hands the file out, while that node is stopped. The
      signature goes into data/localSettings<port>.json (port 59558 unless --port is given). An apk
      has to lie where the node serves it from.
        --root       the keys must be those of this root
        --timestamp  else that of the signature of commands 9-16 if it is of this file, else the
                     modification time of the file
      No private key is ever printed.""";

  private final SuiteRegistry registry;
  private final PrintStream out;
  private final PrintStream err;
  private final Clock clock;

  private UpdateTool(SuiteRegistry registry, PrintStream out, PrintStream err, Clock clock) {
    this.registry = registry;
    this.out = out;
    this.err = err;
    this.clock = clock;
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
    Optional<Call> call = call(args);
    if (call.isEmpty()) {
      err.println(USAGE);
      return WRONG_CALL;
    }
    try {
      new UpdateTool(registry, out, err, clock).sign(call.get());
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
    PolicySigning.RootKeys keys = OperatorInput.keys(call.keys(), err);
    if (call.root().isPresent()) {
      OperatorInput.requireKeysOfRoot(keys, OperatorInput.root("--root", call.root().get()).keys());
    }
    LocalSettings settings = settings(call.port());
    byte[] data = PolicyToolFiles.read("--file", call.file());

    boolean jar = call.artifact() == Artifact.NODE_JAR;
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
      timestamp = modified(file);
      source = "the modification time of the file";
    }
    requireInRange(timestamp);

    UpdateSigning.Signed signed =
        UpdateSigning.sign(registry, call.artifact(), timestamp, data, keys);
    byte[] digest = signed.statement().digest();
    UpdateRecord recorded = jar ? settings.getUpdateV2() : settings.getUpdateAndroidV2();
    long newest = Math.max(oldTimestamp, recorded == null ? oldTimestamp : recorded.getTimestamp());
    // the same file may be signed again with the same timestamp, anything else only above it
    if (timestamp < newest
        || (timestamp == oldTimestamp && !oldBelongs)
        || (recorded != null
            && timestamp == recorded.getTimestamp()
            && !Arrays.equals(digest, recorded.getDigest()))) {
      throw new Failure(
          "the settings hold a signature of another file with this timestamp or a later one;"
              + " an update needs a newer timestamp (see --timestamp)");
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
    out.println(
        "The node must have been stopped during this run: a running one overwrites its settings.");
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

  private static long modified(Path file) throws Failure {
    try {
      return Files.getLastModifiedTime(file).toMillis();
    } catch (IOException e) {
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
  private static void record(int port, Artifact artifact, UpdateRecord record) throws Failure {
    boolean jar = artifact == Artifact.NODE_JAR;
    try {
      LocalSettings.writeUpdateRecord(port, artifact == Artifact.APK, record);
      LocalSettings saved = LocalSettings.read(port);
      UpdateRecord found = jar ? saved.getUpdateV2() : saved.getUpdateAndroidV2();
      if (found == null || !Arrays.equals(found.getSignatureBlock(), record.getSignatureBlock())) {
        throw new Failure("the settings do not hold the new signature after writing them");
      }
    } catch (IOException | RuntimeException e) {
      throw new Failure("cannot write the settings of the node; the signature is not recorded");
    }
  }
}
