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
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Command line tool of the operator: signs a policy with root keys from a file, shows signed
 * policies and loads one into a running node. It generates no root keys and never prints a key; no
 * message repeats the content of a file or the value of an option.
 *
 * <p>The options of {@code sign}, {@code show} and {@code load} are listed in the usage text.
 * {@code load} needs no private key, see {@link PolicyLoad}.
 *
 * <p><b>The log.</b> Every signed policy is recorded in {@code policy-log-<profile>-<hash of the
 * public keys>.bin} before it is written to {@code --out}, in the {@code --log} directory, else
 * beside the key file (symbolic links resolved); {@code .lock} beside it keeps two runs apart. With
 * {@code --log}, a log beside the key file is read and locked too: the higher epoch counts, two
 * different policies of one epoch stop the run, and that log is kept up to date. A new epoch must
 * be higher than the recorded one, and a run whose draft says what the log says hands out the
 * recorded bytes again. <b>Keep the log and back it up</b>: without it, or with an old one, the
 * tool can sign a second policy of an epoch, which nodes cannot resolve. The name follows the keys,
 * so a renamed or copied key file in the same directory finds it; a key file used from several
 * places, hard links included, needs one {@code --log}, and every run has to name it. A validly
 * signed {@code --previous} above the recorded epoch shows that the log is old, and takes its
 * place.
 *
 * <p>The key file is {@code {"format":"redpanda-root-keys","version":1,"rootProfile":32769,
 * "privateKeys":["..."],"publicKeys":["..."]}} with one Base64 key per algorithm of the profile,
 * ascending by algorithm. Of a {@code redpanda-policy-root} file only the profile, the public keys
 * and {@code minPolicyEpoch} are read, and by {@code load} the {@code signedBaseline}. Exit codes:
 * 0 done, 1 refused or failed, 2 wrong call; {@code load} has further ones, see {@link PolicyLoad}.
 */
public final class PolicyTool {

  static final String BASELINE = "baseline";
  static final String BASELINE_RESOURCE = "/crypto-policy-baseline.json";

  private static final String DRAFT_FORMAT = "redpanda-policy-draft";
  private static final int VERSION = 1;

  private static final int DONE = 0;
  private static final int FAILED = 1;
  private static final int WRONG_CALL = 2;

  private static final String FIRST = "--first";
  private static final String BREAK = "--allow-signature-break";
  private static final String RESERVE = "--allow-reserve-set";
  private static final Set<String> FLAGS = Set.of(FIRST, BREAK, RESERVE);

  private static final String USAGE =
      """
      usage: PolicyTool sign --draft <file|baseline> --keys <file> --out <file>
                 [--first | --previous <signed policy> [--previous-root <root file>]]
                 [--root <root file>] [--log <directory>]
                 [--allow-reserve-set] [--allow-signature-break]
             PolicyTool show --policy <file> [--root <root file>]
             PolicyTool load --policy <file> --root <root file> --node <ip:port>
                 [--fingerprint <64 hex digits>]
      sign records each policy before writing --out, in policy-log-<profile>-<key hash>.bin in
      --log, else beside the key file. Keep that log: it stops a second policy of an epoch. A
      repeated run hands out the recorded policy again. --first or --previous is needed while there
      is no log. With --log a log beside the key file counts too. A key file used from another
      directory, also through a hard link, needs one --log in every run.
        --previous       the policy nodes have; else the recorded one counts as distributed
        --previous-root  the root of --previous if another one signed it (only without a log, so
                         not after the first policy of the new root)
        --root           the keys must be those of this root, the epoch not below its minimum
        --allow-reserve-set      accept a weaker node signature set beside the present ones
        --allow-signature-break  stop accepting a node signature set, also if a weaker one takes
                                 its place
      load hands a signed policy to a running node with protocol 24 and confirms it by reading
      back the policy of that node. It needs no private key. --node takes an IP address, no name.
      With --fingerprint, 0, 3 and 4 rest on a finished handshake with that node, which proves its
      epoch, not the bytes of its policy: those tell two policies of one epoch apart only if nobody
      altered them on the way. Without it the answer is not authenticated, and the output says so.
      Exit codes of load:
        0  the node holds exactly this policy
        1  the policy, a file or a value is not usable; nothing was sent
        2  wrong call
        3  the node holds another policy of the same epoch
        4  the node holds a policy of a higher epoch
        5  not confirmed: the node cannot be reached, does not answer as expected or does not show
           the policy within 10 seconds; the message says whether the policy may have been delivered
        6  the node is not the one of --fingerprint; nothing was sent
      No private key is ever printed.""";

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
    Optional<Map<String, String>> options = OperatorInput.options(args, FLAGS);
    try {
      if (options.isPresent() && command.equals("sign") && isSign(options.get())) {
        return tool.sign(options.get());
      }
      if (options.isPresent() && command.equals("show") && isShow(options.get())) {
        return tool.show(options.get());
      }
      if (options.isPresent() && command.equals("load") && PolicyLoad.isCall(options.get())) {
        return PolicyLoad.run(options.get(), registry, out, err, clock, PolicyLoad.Timing.STANDARD);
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

  private static boolean isSign(Map<String, String> options) {
    Set<String> names = options.keySet();
    return !(names.contains(FIRST) && names.contains("--previous"))
        && (names.contains("--previous") || !names.contains("--previous-root"))
        && names.containsAll(List.of("--draft", "--keys", "--out"))
        && Set.of(
                "--draft",
                "--keys",
                "--out",
                "--previous",
                "--previous-root",
                "--root",
                "--log",
                FIRST,
                BREAK,
                RESERVE)
            .containsAll(names);
  }

  private static boolean isShow(Map<String, String> options) {
    Set<String> names = options.keySet();
    return names.contains("--policy") && names.size() == (names.contains("--root") ? 2 : 1);
  }

  private int sign(Map<String, String> options) throws Failure {
    String target = options.get("--out");
    PolicyToolFiles.requireNewTarget("--out", target);
    PolicyDraft draft = draft(options.get("--draft"));
    String keyFile = options.get("--keys");
    PolicySigning.RootKeys keys = OperatorInput.keys(keyFile, err);
    long minEpoch = 0;
    if (options.containsKey("--root")) {
      OperatorInput.RootFile root = OperatorInput.root("--root", options.get("--root"));
      OperatorInput.requireKeysOfRoot(keys, root.keys());
      minEpoch = root.minPolicyEpoch();
    }
    // the log and its lock are named after the public keys: not before they belong to the file
    PolicySigning.requireKeys(registry, keys);
    Optional<PolicySigning.PublicRoot> previousRoot = Optional.empty();
    if (options.containsKey("--previous-root")) {
      previousRoot =
          Optional.of(OperatorInput.root("--previous-root", options.get("--previous-root")).keys());
    }
    Optional<byte[]> previous = Optional.empty();
    if (options.containsKey("--previous")) {
      previous = Optional.of(PolicyToolFiles.read("--previous", options.get("--previous")));
    }
    PolicySigning.Signed signed;
    try (PolicyToolFiles.Log log =
        PolicyToolFiles.log(
            "--keys", keyFile, options.get("--log"), keys.rootProfile(), keys.publicKeys())) {
      Optional<byte[]> lastSigned = lastSigned(log, keys);
      if (previous.isPresent() && previousRoot.isEmpty() && lastSigned.isPresent()) {
        lastSigned = Optional.of(newer(log, keys, lastSigned.get(), previous.get()));
      }
      signed =
          PolicySigning.sign(
              registry,
              keys,
              new PolicySigning.Request(
                  draft,
                  clock.instant().getEpochSecond(),
                  previous,
                  previousRoot,
                  lastSigned,
                  options.containsKey(FIRST),
                  draft(BASELINE),
                  minEpoch,
                  options.containsKey(RESERVE),
                  options.containsKey(BREAK)));
      signed.warnings().forEach(warning -> err.println("warning: " + warning));
      // recorded before anybody can get hold of it; a repeated run brings the logs up to date
      log.record(signed.signedPolicy());
    }
    try {
      PolicyToolFiles.writeNew("--out", target, signed.signedPolicy());
    } catch (Failure e) {
      throw new Failure(e.getMessage() + "; recorded; run again with another --out");
    }
    PolicySigning.describe(registry, signed.signedPolicy()).forEach(out::println);
    if (signed.alreadySigned()) {
      out.println("already signed: these are the bytes of the earlier run");
    }
    out.println("written to the file given with --out");
    return DONE;
  }

  /**
   * The recorded policy of the highest epoch. A record that is not a policy of these keys is
   * returned as it is, for the signing rules to refuse.
   */
  private Optional<byte[]> lastSigned(PolicyToolFiles.Log log, PolicySigning.RootKeys keys)
      throws Failure {
    Optional<byte[]> last = Optional.empty();
    long highest = 0;
    for (byte[] record : log.records()) {
      long epoch = PolicySigning.signedEpoch(registry, publicRoot(keys), record);
      if (epoch == 0) {
        return Optional.of(record);
      }
      if (epoch == highest && !Arrays.equals(record, last.orElseThrow())) {
        throw new Failure(
            "the logs in --log and beside the key file hold two different policies of epoch "
                + epoch
                + "; move away the one that nodes do not have");
      }
      if (epoch > highest) {
        highest = epoch;
        last = Optional.of(record);
      }
    }
    return last;
  }

  /**
   * The newer of the recorded and the previous policy. A previous one above the record proves the
   * record old; it is recorded at once, so that it stays the floor whatever this run does.
   */
  private byte[] newer(
      PolicyToolFiles.Log log, PolicySigning.RootKeys keys, byte[] recorded, byte[] previous)
      throws Failure {
    PolicySigning.PublicRoot own = publicRoot(keys);
    long last = PolicySigning.signedEpoch(registry, own, recorded);
    long given = PolicySigning.signedEpoch(registry, own, previous);
    if (last == 0 || given <= last) {
      return recorded;
    }
    err.println(
        "warning: the log is old: it has epoch "
            + last
            + ", --previous is signed with these keys and has epoch "
            + given
            + "; that one is recorded and followed");
    log.record(previous);
    return previous;
  }

  private static PolicySigning.PublicRoot publicRoot(PolicySigning.RootKeys keys) {
    return new PolicySigning.PublicRoot(keys.rootProfile(), keys.publicKeys());
  }

  private int show(Map<String, String> options) throws Failure {
    byte[] policy = PolicyToolFiles.read("--policy", options.get("--policy"));
    PolicySigning.describe(registry, policy).forEach(out::println);
    String rootFile = options.get("--root");
    if (rootFile == null) {
      out.println("root signatures: not checked");
      return DONE;
    }
    OperatorInput.RootFile root = OperatorInput.root("--root", rootFile);
    boolean valid =
        PolicySigning.verify(registry, root.keys().rootProfile(), root.keys().publicKeys(), policy);
    out.println("root signatures: " + (valid ? "valid" : "INVALID"));
    if (!valid) {
      return FAILED;
    }
    if (PolicySigning.signedEpoch(registry, root.keys(), policy) < root.minPolicyEpoch()) {
      out.println(
          "epoch BELOW the minPolicyEpoch of the root, "
              + root.minPolicyEpoch()
              + ": nodes with this root reject it");
      return FAILED;
    }
    return DONE;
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
