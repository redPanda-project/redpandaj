package im.redpanda.updater;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.stream.JsonReader;
import im.redpanda.core.StateFormat;
import im.redpanda.identity.crypt.Sha256Hash;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.StringReader;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermission;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * The files of {@link PolicyTool} and the other tools of the operator. Its messages name the option
 * a file was given with, never the value: that could be a key typed in the wrong place.
 */
final class PolicyToolFiles {

  private static final String LOG_PREFIX = "policy-log-";
  private static final String LOG_SUFFIX = ".bin";
  private static final String LOCK_SUFFIX = ".lock";

  /** Bytes of the hash of the public keys in the name of a log. */
  private static final int NAMED_HASH_BYTES = 8;

  /** A failure whose message is safe to print. */
  static final class Failure extends Exception {
    private static final long serialVersionUID = 1L;

    Failure(String message) {
      super(message);
    }
  }

  /** The logs of the keys, held while one run signs with them. */
  static final class Log implements AutoCloseable {
    private final List<FileChannel> locks = new ArrayList<>();
    private final Path record;
    private final Optional<Path> beside;

    private Log(Path record, Optional<Path> beside) {
      this.record = record;
      this.beside = beside;
    }

    /** The records there are: that of the log that is written, then one beside the key file. */
    List<byte[]> records() throws Failure {
      List<byte[]> records = new ArrayList<>();
      read(record).ifPresent(records::add);
      if (beside.isPresent()) {
        read(beside.get()).ifPresent(records::add);
      }
      return records;
    }

    /**
     * Records a signed policy; it is durable when this returns. A record beside the key file is
     * brought up to date first, so that nothing is recorded if it cannot be written.
     */
    void record(byte[] signedPolicy) throws Failure {
      if (beside.isPresent() && read(beside.get()).isPresent()) {
        write(beside.get(), signedPolicy);
      }
      write(record, signedPolicy);
    }

    private static Optional<byte[]> read(Path file) throws Failure {
      // notExists, not !exists: a record that cannot be looked at is not an absent one
      if (Files.notExists(file, LinkOption.NOFOLLOW_LINKS)) {
        return Optional.empty();
      }
      try {
        return Optional.of(Files.readAllBytes(file));
      } catch (IOException e) {
        throw new Failure("cannot read the record of these keys (" + kind(e) + ")");
      }
    }

    private static void write(Path file, byte[] signedPolicy) throws Failure {
      if (holds(file, signedPolicy)) {
        return;
      }
      try {
        StateFormat.writeOwnerOnly(file.toFile(), signedPolicy);
      } catch (IOException e) {
        throw new Failure(
            "cannot write the record of these keys (" + kind(e) + "); nothing is handed out");
      }
    }

    /** Whether there is nothing to write; what cannot be read is left to the write to report. */
    private static boolean holds(Path file, byte[] signedPolicy) {
      try {
        return Arrays.equals(Files.readAllBytes(file), signedPolicy);
      } catch (IOException e) {
        return false;
      }
    }

    @Override
    public void close() throws Failure {
      Failure failure = null;
      for (FileChannel lock : locks) {
        try {
          lock.close();
        } catch (IOException e) {
          failure = new Failure("cannot release the lock of the log (" + kind(e) + ")");
        }
      }
      if (failure != null) {
        throw failure;
      }
    }
  }

  private PolicyToolFiles() {}

  /**
   * Locks the logs of these keys against a second run. They are named after the public keys; one
   * lies in {@code directory}, one beside the key file that symbolic links lead to, which is the
   * same if {@code directory} is not given.
   *
   * @param directory the value of {@code --log}, null if not given
   */
  static Log log(
      String option, String keyFile, String directory, int rootProfile, List<byte[]> publicKeys)
      throws Failure {
    Path keyDirectory;
    try {
      keyDirectory = Objects.requireNonNull(path(option, keyFile).toRealPath().getParent());
    } catch (IOException e) {
      throw unreadable(option, e);
    }
    Path written = directory == null ? keyDirectory : path("--log", directory);
    boolean apart = !same(written, keyDirectory);
    ByteArrayOutputStream named = new ByteArrayOutputStream();
    publicKeys.forEach(named::writeBytes);
    String name =
        LOG_PREFIX
            + rootProfile
            + "-"
            + HexFormat.of()
                .formatHex(Sha256Hash.create(named.toByteArray()).getBytes(), 0, NAMED_HASH_BYTES);
    Log log =
        new Log(
            written.resolve(name + LOG_SUFFIX),
            apart ? Optional.of(keyDirectory.resolve(name + LOG_SUFFIX)) : Optional.empty());
    boolean locked = false;
    try {
      String where =
          directory == null ? "beside the file given with " + option : "given with --log";
      log.locks.add(lock(written.resolve(name + LOCK_SUFFIX), where));
      if (apart) {
        lockIfWritable(log, keyDirectory, name, "beside the file given with " + option);
      }
      locked = true;
    } finally {
      if (!locked) {
        log.locks.forEach(PolicyToolFiles::closeQuietly);
      }
    }
    return log;
  }

  /** A directory that nothing can be written to may lack the lock: nothing is recorded there. */
  private static void lockIfWritable(Log log, Path directory, String name, String where)
      throws Failure {
    Path file = directory.resolve(name + LOCK_SUFFIX);
    if (Files.isWritable(directory) || Files.exists(file)) {
      log.locks.add(lock(file, where));
    }
  }

  private static FileChannel lock(Path file, String where) throws Failure {
    FileChannel channel = null;
    boolean locked = false;
    try {
      channel = FileChannel.open(file, StandardOpenOption.CREATE, StandardOpenOption.WRITE);
      FileLock lock = channel.tryLock();
      locked = lock != null;
    } catch (OverlappingFileLockException e) {
      locked = false;
    } catch (IOException e) {
      throw new Failure("cannot lock the log " + where + " (" + kind(e) + ")");
    } finally {
      if (!locked && channel != null) {
        closeQuietly(channel);
      }
    }
    if (!locked) {
      throw new Failure("another run is signing with these keys");
    }
    return channel;
  }

  private static boolean same(Path one, Path other) {
    try {
      return Files.isSameFile(one, other);
    } catch (IOException e) {
      return false;
    }
  }

  private static void closeQuietly(FileChannel channel) {
    try {
      channel.close();
    } catch (IOException e) {
      // nothing was written through it
    }
  }

  static byte[] read(String option, String file) throws Failure {
    try {
      return Files.readAllBytes(path(option, file));
    } catch (IOException e) {
      throw unreadable(option, e);
    }
  }

  /** What to warn about who can read the key file. */
  static Optional<String> keyFileWarning(String option, String file) throws Failure {
    try {
      Set<PosixFilePermission> permissions = Files.getPosixFilePermissions(path(option, file));
      return permissions.contains(PosixFilePermission.GROUP_READ)
              || permissions.contains(PosixFilePermission.OTHERS_READ)
          ? Optional.of("the key file is readable by others than its owner")
          : Optional.empty();
    } catch (IOException | UnsupportedOperationException e) {
      return Optional.of("cannot check who can read the key file");
    }
  }

  /** Fails early, before anything is signed, if the output could not be written. */
  static void requireNewTarget(String option, String file) throws Failure {
    Path target = path(option, file).toAbsolutePath();
    if (Files.exists(target, LinkOption.NOFOLLOW_LINKS)) {
      throw exists(option);
    }
    Path directory = target.getParent();
    if (directory == null || !Files.isDirectory(directory) || !Files.isWritable(directory)) {
      throw new Failure("the directory of the file given with " + option + " cannot be written to");
    }
  }

  /** Writes a whole new file or none; an existing one is never touched. */
  static void writeNew(String option, String file, byte[] bytes) throws Failure {
    Path target = path(option, file).toAbsolutePath();
    Path tmp =
        target.resolveSibling(target.getFileName() + "." + ProcessHandle.current().pid() + ".tmp");
    try {
      try {
        Files.deleteIfExists(tmp);
        try (FileChannel out =
            FileChannel.open(tmp, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
          ByteBuffer buffer = ByteBuffer.wrap(bytes);
          while (buffer.hasRemaining()) {
            out.write(buffer);
          }
          out.force(true);
        }
        // unlike a rename, a link never replaces a file
        Files.createLink(target, tmp);
      } finally {
        Files.deleteIfExists(tmp);
      }
      if (target.getFileSystem().supportedFileAttributeViews().contains("posix")) {
        try (FileChannel directory =
            FileChannel.open(Objects.requireNonNull(target.getParent()), StandardOpenOption.READ)) {
          directory.force(true);
        }
      }
    } catch (FileAlreadyExistsException e) {
      throw exists(option);
    } catch (IOException | UnsupportedOperationException e) {
      throw new Failure("cannot write the file given with " + option + " (" + kind(e) + ")");
    }
  }

  /**
   * A JSON object of this format, with no name twice anywhere: a parser would silently keep the
   * last.
   */
  static JsonObject document(byte[] content, String format, int version) throws IOException {
    JsonObject json = StateFormat.parse(content, format, version);
    if (number(json.get("version")) != version) {
      throw new IOException("wrong version");
    }
    rejectDuplicateNames(new String(content, StandardCharsets.UTF_8));
    return json;
  }

  private static void rejectDuplicateNames(String content) throws IOException {
    try (JsonReader reader = new JsonReader(new StringReader(content))) {
      // one entry per open object or array, not the call stack: the nesting is the file's choice
      Deque<Set<String>> open = new ArrayDeque<>();
      do {
        switch (reader.peek()) {
          case BEGIN_OBJECT -> {
            reader.beginObject();
            open.push(new HashSet<>());
          }
          case BEGIN_ARRAY -> {
            reader.beginArray();
            open.push(new HashSet<>());
          }
          case END_OBJECT -> {
            reader.endObject();
            open.pop();
          }
          case END_ARRAY -> {
            reader.endArray();
            open.pop();
          }
          case NAME -> {
            if (!open.element().add(reader.nextName())) {
              throw new IOException("a name appears twice");
            }
          }
          default -> reader.skipValue();
        }
      } while (!open.isEmpty());
    }
  }

  static void onlyMembers(JsonObject object, String... known) throws IOException {
    if (!Set.of(known).containsAll(object.keySet())) {
      throw new IOException("unknown member");
    }
  }

  static JsonArray array(JsonObject object, String member) throws IOException {
    JsonElement element = object.get(member);
    if (element == null || !element.isJsonArray()) {
      throw new IOException("missing array");
    }
    return element.getAsJsonArray();
  }

  static List<byte[]> base64List(JsonObject object, String member) throws IOException {
    List<byte[]> values = new ArrayList<>();
    for (JsonElement element : array(object, member)) {
      JsonObject holder = new JsonObject();
      holder.add(member, element);
      byte[] bytes = StateFormat.optBase64(holder, member);
      if (bytes == null) {
        throw new IOException("missing value");
      }
      values.add(bytes);
    }
    return values;
  }

  static String text(JsonElement element) throws IOException {
    if (element == null || !element.isJsonPrimitive() || !element.getAsJsonPrimitive().isString()) {
      throw new IOException("not a string");
    }
    return element.getAsString();
  }

  /** A whole number that fits; Gson would cut fractions and wrap large values. */
  static long number(JsonElement element) throws IOException {
    if (element == null || !element.isJsonPrimitive() || !element.getAsJsonPrimitive().isNumber()) {
      throw new IOException("not a number");
    }
    return Long.parseLong(element.getAsString());
  }

  private static Path path(String option, String file) throws Failure {
    try {
      return Path.of(file);
    } catch (InvalidPathException e) {
      throw new Failure("not a file name given with " + option);
    }
  }

  private static Failure exists(String option) {
    return new Failure("the file given with " + option + " exists and is not overwritten");
  }

  private static Failure unreadable(String option, IOException e) {
    return new Failure("cannot read the file given with " + option + " (" + kind(e) + ")");
  }

  private static String kind(Exception e) {
    return e.getClass().getSimpleName();
  }
}
