package im.redpanda.updater;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import im.redpanda.core.StateFormat;
import im.redpanda.crypto.policy.PolicyDraft;
import im.redpanda.crypto.policy.PolicySigning;
import im.redpanda.crypto.suite.Protocol24Suites;
import im.redpanda.crypto.suite.SuiteRegistry;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.PrintStream;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermission;
import java.time.Clock;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Command line tool of the operator: signs a policy with root keys from a file and shows signed
 * policies. It generates no keys and never prints one, so no message repeats the content of a file.
 *
 * <pre>
 * java -cp redpanda.jar im.redpanda.updater.PolicyTool sign --draft &lt;file|baseline&gt;
 *     --keys &lt;file&gt; (--previous &lt;signed policy&gt; | --first) --out &lt;file&gt;
 * java -cp redpanda.jar im.redpanda.updater.PolicyTool show --policy &lt;file&gt; [--keys &lt;file&gt;]
 * </pre>
 *
 * <p>The key file is {@code {"format":"redpanda-root-keys","version":1,"rootProfile":32769,
 * "privateKeys":["..."]}} with one Base64 key per algorithm of the profile, ascending by algorithm.
 * Exit codes: 0 done, 1 refused or failed, 2 wrong call.
 */
public final class PolicyTool {

  static final String BASELINE = "baseline";
  static final String BASELINE_RESOURCE = "/crypto-policy-baseline.json";

  private static final String DRAFT_FORMAT = "redpanda-policy-draft";
  private static final String KEYS_FORMAT = "redpanda-root-keys";
  private static final int VERSION = 1;

  private static final int DONE = 0;
  private static final int FAILED = 1;
  private static final int WRONG_CALL = 2;

  private static final String USAGE =
      """
      usage: PolicyTool sign --draft <file|baseline> --keys <file> \
      (--previous <signed policy> | --first) --out <file>
             PolicyTool show --policy <file> [--keys <file>]""";

  /** A failure whose message is safe to print. */
  private static final class Failure extends Exception {
    private static final long serialVersionUID = 1L;

    Failure(String message) {
      super(message);
    }
  }

  private record RootKeys(int rootProfile, List<byte[]> privateKeys) {
    @Override
    public String toString() {
      return "RootKeys[" + rootProfile + "]";
    }
  }

  private final SuiteRegistry registry;
  private final PrintStream out;
  private final PrintStream err;
  private final Clock clock;

  private PolicyTool(SuiteRegistry registry, PrintStream out, PrintStream err, Clock clock) {
    this.registry = registry;
    this.out = out;
    this.err = err;
    this.clock = clock;
  }

  public static void main(String[] args) {
    System.exit(run(args, Protocol24Suites.registry(), System.out, System.err, Clock.systemUTC()));
  }

  static int run(
      String[] args, SuiteRegistry registry, PrintStream out, PrintStream err, Clock clock) {
    PolicyTool tool = new PolicyTool(registry, out, err, clock);
    String command = args.length == 0 ? "" : args[0];
    Optional<Map<String, String>> options = options(args);
    try {
      if (options.isPresent() && command.equals("sign") && isSign(options.get())) {
        return tool.sign(options.get());
      }
      if (options.isPresent() && command.equals("show") && isShow(options.get())) {
        return tool.show(options.get());
      }
      err.println(USAGE);
      return WRONG_CALL;
    } catch (Failure | IllegalArgumentException e) {
      err.println("error: " + e.getMessage());
    } catch (RuntimeException e) {
      // only the class: what an unexpected message quotes is unknown
      err.println("error: " + e.getClass().getSimpleName());
    }
    return FAILED;
  }

  /** The options after the command; empty if one is repeated, unknown in form or lacks a value. */
  private static Optional<Map<String, String>> options(String[] args) {
    Map<String, String> options = new LinkedHashMap<>();
    for (int i = 1; i < args.length; i++) {
      String name = args[i];
      String value = "";
      if (!name.equals("--first")) {
        if (!name.startsWith("--") || i + 1 == args.length || args[i + 1].startsWith("--")) {
          return Optional.empty();
        }
        value = args[++i];
      }
      if (options.put(name, value) != null) {
        return Optional.empty();
      }
    }
    return Optional.of(options);
  }

  private static boolean isSign(Map<String, String> options) {
    Set<String> names = options.keySet();
    boolean first = names.contains("--first");
    return first != names.contains("--previous")
        && names.size() == 4
        && names.containsAll(List.of("--draft", "--keys", "--out"));
  }

  private static boolean isShow(Map<String, String> options) {
    Set<String> names = options.keySet();
    return names.contains("--policy") && names.size() == (names.contains("--keys") ? 2 : 1);
  }

  private int sign(Map<String, String> options) throws Failure {
    Path target = Path.of(options.get("--out"));
    // before the slow signature; the write below refuses an existing file as well
    if (Files.exists(target, LinkOption.NOFOLLOW_LINKS)) {
      throw new Failure(target + " exists and is not overwritten");
    }
    PolicyDraft draft = draft(options.get("--draft"));
    RootKeys keys = keys(Path.of(options.get("--keys")));
    String previous = options.get("--previous");
    PolicySigning.Signed signed =
        PolicySigning.sign(
            registry,
            keys.rootProfile(),
            keys.privateKeys(),
            draft,
            clock.instant().getEpochSecond(),
            previous == null ? Optional.empty() : Optional.of(read(Path.of(previous))));
    signed.warnings().forEach(warning -> err.println("warning: " + warning));
    write(target, signed.signedPolicy());
    PolicySigning.describe(registry, signed.signedPolicy()).forEach(out::println);
    out.println("written to " + target);
    return DONE;
  }

  private int show(Map<String, String> options) throws Failure {
    byte[] policy = read(Path.of(options.get("--policy")));
    PolicySigning.describe(registry, policy).forEach(out::println);
    String keyFile = options.get("--keys");
    if (keyFile == null) {
      out.println("root signatures: not checked");
      return DONE;
    }
    RootKeys keys = keys(Path.of(keyFile));
    boolean valid = PolicySigning.verify(registry, keys.rootProfile(), keys.privateKeys(), policy);
    out.println("root signatures: " + (valid ? "valid" : "INVALID"));
    return valid ? DONE : FAILED;
  }

  private static byte[] read(Path file) throws Failure {
    try {
      return Files.readAllBytes(file);
    } catch (IOException e) {
      throw new Failure("cannot read " + file + " (" + e.getClass().getSimpleName() + ")");
    }
  }

  private static void write(Path file, byte[] bytes) throws Failure {
    try (OutputStream stream =
        Files.newOutputStream(file, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
      stream.write(bytes);
    } catch (FileAlreadyExistsException e) {
      throw new Failure(file + " exists and is not overwritten");
    } catch (IOException e) {
      throw new Failure("cannot write " + file + " (" + e.getClass().getSimpleName() + ")");
    }
  }

  private RootKeys keys(Path file) throws Failure {
    byte[] content = read(file);
    warnIfOthersCanRead(file);
    // the cause is dropped: a parser message may quote the content
    try {
      JsonObject json = StateFormat.parse(content, KEYS_FORMAT, VERSION);
      List<byte[]> privateKeys = new ArrayList<>();
      for (JsonElement key : json.getAsJsonArray("privateKeys")) {
        JsonObject holder = new JsonObject();
        holder.add("key", key);
        byte[] bytes = StateFormat.optBase64(holder, "key");
        if (bytes == null) {
          throw new IOException("missing key");
        }
        privateKeys.add(bytes);
      }
      return new RootKeys(StateFormat.optInt(json, "rootProfile", -1), privateKeys);
    } catch (IOException | RuntimeException e) {
      throw new Failure(
          "cannot read the key file " + file + ": not a " + KEYS_FORMAT + " file of version 1");
    }
  }

  private void warnIfOthersCanRead(Path file) {
    try {
      Set<PosixFilePermission> permissions = Files.getPosixFilePermissions(file);
      if (permissions.contains(PosixFilePermission.GROUP_READ)
          || permissions.contains(PosixFilePermission.OTHERS_READ)) {
        err.println("warning: the key file " + file + " is readable by others than its owner");
      }
    } catch (IOException | UnsupportedOperationException e) {
      err.println("warning: cannot check who can read the key file " + file);
    }
  }

  /** The draft of this name: the built-in baseline or a file. */
  static PolicyDraft draft(String name) throws Failure {
    byte[] content = name.equals(BASELINE) ? baseline() : read(Path.of(name));
    try {
      JsonObject json = StateFormat.parse(content, DRAFT_FORMAT, VERSION);
      onlyMembers(json, "format", "version", "epoch", "rules", "nodeSignatureSets");
      List<PolicyDraft.Rule> rules = new ArrayList<>();
      for (JsonElement element : array(json, "rules")) {
        JsonObject rule = element.getAsJsonObject();
        onlyMembers(rule, "suite", "state", "sunsetHint");
        rules.add(
            new PolicyDraft.Rule(
                text(rule.get("suite")),
                text(rule.get("state")),
                rule.has("sunsetHint") ? number(rule.get("sunsetHint")) : 0));
      }
      List<String> sets = new ArrayList<>();
      for (JsonElement set : array(json, "nodeSignatureSets")) {
        sets.add(text(set));
      }
      return new PolicyDraft(number(json.get("epoch")), rules, sets);
    } catch (IOException | RuntimeException e) {
      // the file may be a key file given by mistake, so nothing of it is repeated
      throw new Failure(
          "cannot read the draft " + name + ": not a " + DRAFT_FORMAT + " file of version 1");
    }
  }

  private static byte[] baseline() throws Failure {
    try (InputStream in = PolicyTool.class.getResourceAsStream(BASELINE_RESOURCE)) {
      if (in == null) {
        throw new Failure("this build has no baseline draft");
      }
      return in.readAllBytes();
    } catch (IOException e) {
      throw new Failure("cannot read the baseline draft");
    }
  }

  private static void onlyMembers(JsonObject object, String... known) throws IOException {
    if (!Set.of(known).containsAll(object.keySet())) {
      throw new IOException("unknown member");
    }
  }

  private static JsonArray array(JsonObject object, String member) throws IOException {
    JsonElement element = object.get(member);
    if (element == null || !element.isJsonArray()) {
      throw new IOException("missing array");
    }
    return element.getAsJsonArray();
  }

  private static String text(JsonElement element) throws IOException {
    if (element == null || !element.isJsonPrimitive() || !element.getAsJsonPrimitive().isString()) {
      throw new IOException("not a string");
    }
    return element.getAsString();
  }

  /** A whole number that fits; Gson would cut fractions and wrap large values. */
  private static long number(JsonElement element) throws IOException {
    if (element == null || !element.isJsonPrimitive() || !element.getAsJsonPrimitive().isNumber()) {
      throw new IOException("not a number");
    }
    return Long.parseLong(element.getAsString());
  }
}
