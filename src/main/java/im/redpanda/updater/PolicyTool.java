package im.redpanda.updater;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import im.redpanda.crypto.policy.PolicyDraft;
import im.redpanda.crypto.policy.PolicySigning;
import im.redpanda.crypto.suite.Protocol24Suites;
import im.redpanda.crypto.suite.SuiteRegistry;
import im.redpanda.updater.PolicyToolFiles.Failure;
import java.io.IOException;
import java.io.InputStream;
import java.io.PrintStream;
import java.time.Clock;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Command line tool of the operator: signs a policy with root keys from a file and shows signed
 * policies. It generates no keys and never prints one; no message repeats the content of a file or
 * the value of an option.
 *
 * <pre>
 * java -cp redpanda.jar im.redpanda.updater.PolicyTool sign --draft &lt;file|baseline&gt;
 *     --keys &lt;file&gt; --out &lt;file&gt; [--previous &lt;signed policy&gt; | --first]
 *     [--allow-signature-break]
 * java -cp redpanda.jar im.redpanda.updater.PolicyTool show --policy &lt;file&gt; [--root &lt;file&gt;]
 * </pre>
 *
 * <p><b>How a policy is signed.</b> The first one with a key file takes {@code --first}, or {@code
 * --previous} if an earlier one exists elsewhere. Every signed policy is recorded in {@code <key
 * file>.last-policy} before it is written to {@code --out}. From then on that record is the
 * predecessor: {@code --first} is refused and {@code --previous}, if given, must be that policy. A
 * run whose draft says what the record says hands out the recorded bytes again, so a run can be
 * repeated. <b>The record belongs to the key file</b>: move it along with the key file and back it
 * up. Without it, or with an old one, the tool can sign a second policy of an epoch, which nodes
 * cannot resolve. {@code <key file>.lock} keeps two runs apart. To change the root, sign with the
 * new key file and {@code --first}.
 *
 * <p>The key file is {@code {"format":"redpanda-root-keys","version":1,"rootProfile":32769,
 * "privateKeys":["..."],"publicKeys":["..."]}} with one Base64 key per algorithm of the profile,
 * ascending by algorithm. {@code --root} takes a {@code redpanda-policy-root} file, of which only
 * the profile and the public keys are read. Exit codes: 0 done, 1 refused or failed, 2 wrong call.
 */
public final class PolicyTool {

  static final String BASELINE = "baseline";
  static final String BASELINE_RESOURCE = "/crypto-policy-baseline.json";

  private static final String DRAFT_FORMAT = "redpanda-policy-draft";
  private static final String KEYS_FORMAT = "redpanda-root-keys";
  private static final String ROOT_FORMAT = "redpanda-policy-root";
  private static final int VERSION = 1;

  private static final int DONE = 0;
  private static final int FAILED = 1;
  private static final int WRONG_CALL = 2;

  private static final String FIRST = "--first";
  private static final String BREAK = "--allow-signature-break";

  private static final String USAGE =
      """
      usage: PolicyTool sign --draft <file|baseline> --keys <file> --out <file>
                             [--previous <signed policy> | --first] [--allow-signature-break]
             PolicyTool show --policy <file> [--root <root file>]
      sign records each policy in <key file>.last-policy before writing --out. Keep that record with
      the key file and back it up: it is what stops a second policy of the same epoch. A repeated
      run hands out the recorded policy again. --first or --previous is needed while there is no
      record. No private key is ever printed.""";

  private record RootFile(int rootProfile, List<byte[]> publicKeys) {}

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
      if (!name.equals(FIRST) && !name.equals(BREAK)) {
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
    return !(names.contains(FIRST) && names.contains("--previous"))
        && names.containsAll(List.of("--draft", "--keys", "--out"))
        && Set.of("--draft", "--keys", "--out", "--previous", FIRST, BREAK).containsAll(names);
  }

  private static boolean isShow(Map<String, String> options) {
    Set<String> names = options.keySet();
    return names.contains("--policy") && names.size() == (names.contains("--root") ? 2 : 1);
  }

  private int sign(Map<String, String> options) throws Failure {
    String target = options.get("--out");
    PolicyToolFiles.requireNewTarget("--out", target);
    PolicyDraft draft = draft(options.get("--draft"));
    PolicySigning.Signed signed;
    String keyFile = options.get("--keys");
    try (PolicyToolFiles.KeyLock lock = PolicyToolFiles.lock("--keys", keyFile)) {
      PolicySigning.RootKeys keys = keys(keyFile);
      String previous = options.get("--previous");
      signed =
          PolicySigning.sign(
              registry,
              keys,
              new PolicySigning.Request(
                  draft,
                  clock.instant().getEpochSecond(),
                  previous == null
                      ? Optional.empty()
                      : Optional.of(PolicyToolFiles.read("--previous", previous)),
                  lock.lastSigned(),
                  options.containsKey(FIRST),
                  draft(BASELINE),
                  options.containsKey(BREAK)));
      signed.warnings().forEach(warning -> err.println("warning: " + warning));
      // recorded before anybody can get hold of it
      if (!signed.alreadySigned()) {
        lock.record(signed.signedPolicy());
      }
    }
    PolicyToolFiles.writeNew("--out", target, signed.signedPolicy());
    PolicySigning.describe(registry, signed.signedPolicy()).forEach(out::println);
    if (signed.alreadySigned()) {
      out.println("already signed: these are the bytes of the earlier run");
    }
    out.println("written to the file given with --out");
    return DONE;
  }

  private int show(Map<String, String> options) throws Failure {
    byte[] policy = PolicyToolFiles.read("--policy", options.get("--policy"));
    PolicySigning.describe(registry, policy).forEach(out::println);
    String rootFile = options.get("--root");
    if (rootFile == null) {
      out.println("root signatures: not checked");
      return DONE;
    }
    RootFile root = root(rootFile);
    boolean valid = PolicySigning.verify(registry, root.rootProfile(), root.publicKeys(), policy);
    out.println("root signatures: " + (valid ? "valid" : "INVALID"));
    return valid ? DONE : FAILED;
  }

  private PolicySigning.RootKeys keys(String file) throws Failure {
    byte[] content = PolicyToolFiles.read("--keys", file);
    PolicyToolFiles.keyFileWarning("--keys", file)
        .ifPresent(warning -> err.println("warning: " + warning));
    // the cause is dropped: a parser message may quote the content
    try {
      JsonObject json = PolicyToolFiles.document(content, KEYS_FORMAT, VERSION);
      PolicyToolFiles.onlyMembers(
          json, "format", "version", "rootProfile", "privateKeys", "publicKeys");
      return new PolicySigning.RootKeys(
          profile(json),
          PolicyToolFiles.base64List(json, "privateKeys"),
          PolicyToolFiles.base64List(json, "publicKeys"));
    } catch (IOException | RuntimeException e) {
      throw new Failure(
          "cannot read the key file: not a " + KEYS_FORMAT + " file of version " + VERSION);
    }
  }

  /** Of a root file only what verifying needs; the node reads and checks the rest. */
  private static RootFile root(String file) throws Failure {
    byte[] content = PolicyToolFiles.read("--root", file);
    try {
      JsonObject json = PolicyToolFiles.document(content, ROOT_FORMAT, VERSION);
      return new RootFile(profile(json), PolicyToolFiles.base64List(json, "publicKeys"));
    } catch (IOException | RuntimeException e) {
      throw new Failure(
          "cannot read the root file: not a " + ROOT_FORMAT + " file of version " + VERSION);
    }
  }

  private static int profile(JsonObject json) throws IOException {
    return Math.toIntExact(PolicyToolFiles.number(json.get("rootProfile")));
  }

  /** The draft of this name: the built-in baseline or a file. */
  static PolicyDraft draft(String name) throws Failure {
    byte[] content = name.equals(BASELINE) ? baseline() : PolicyToolFiles.read("--draft", name);
    try {
      JsonObject json = PolicyToolFiles.document(content, DRAFT_FORMAT, VERSION);
      PolicyToolFiles.onlyMembers(json, "format", "version", "epoch", "rules", "nodeSignatureSets");
      List<PolicyDraft.Rule> rules = new ArrayList<>();
      for (JsonElement element : PolicyToolFiles.array(json, "rules")) {
        JsonObject rule = element.getAsJsonObject();
        PolicyToolFiles.onlyMembers(rule, "suite", "state", "sunsetHint");
        rules.add(
            new PolicyDraft.Rule(
                PolicyToolFiles.text(rule.get("suite")),
                PolicyToolFiles.text(rule.get("state")),
                rule.has("sunsetHint") ? PolicyToolFiles.number(rule.get("sunsetHint")) : 0));
      }
      List<String> sets = new ArrayList<>();
      for (JsonElement set : PolicyToolFiles.array(json, "nodeSignatureSets")) {
        sets.add(PolicyToolFiles.text(set));
      }
      return new PolicyDraft(PolicyToolFiles.number(json.get("epoch")), rules, sets);
    } catch (IOException | RuntimeException e) {
      // the file may be a key file given by mistake, so nothing of it is repeated
      throw new Failure("cannot read the draft: not a " + DRAFT_FORMAT + " file of version 1");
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
}
