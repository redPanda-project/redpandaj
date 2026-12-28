package im.redpanda.updater;

import com.google.gson.JsonObject;
import im.redpanda.crypto.policy.PolicySigning;
import im.redpanda.updater.PolicyToolFiles.Failure;
import java.io.IOException;
import java.io.PrintStream;
import java.util.Arrays;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * What the operator's tools take alike: the options of a call, the key file and the root file (both
 * described at {@link PolicyTool}). No message repeats the content of a file.
 */
final class OperatorInput {

  private static final String KEYS_FORMAT = "redpanda-root-keys";
  private static final String ROOT_FORMAT = "redpanda-policy-root";
  private static final int VERSION = 1;

  record RootFile(PolicySigning.PublicRoot keys, long minPolicyEpoch) {}

  private OperatorInput() {}

  /** The options after the command; empty if one is repeated, unknown in form or lacks a value. */
  static Optional<Map<String, String>> options(String[] args, Set<String> flags) {
    Map<String, String> options = new LinkedHashMap<>();
    for (int i = 1; i < args.length; i++) {
      String name = args[i];
      String value = "";
      if (!flags.contains(name)) {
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

  /** The keys of the file given with --keys, with a warning if others can read it. */
  static PolicySigning.RootKeys keys(String file, PrintStream err) throws Failure {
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

  /** Of a root file only what the tools need; the node reads and checks the rest. */
  static RootFile root(String option, String file) throws Failure {
    byte[] content = PolicyToolFiles.read(option, file);
    try {
      JsonObject json = PolicyToolFiles.document(content, ROOT_FORMAT, VERSION);
      return new RootFile(
          new PolicySigning.PublicRoot(
              profile(json), PolicyToolFiles.base64List(json, "publicKeys")),
          PolicyToolFiles.number(json.get("minPolicyEpoch")));
    } catch (IOException | RuntimeException e) {
      throw new Failure(
          "cannot read the file given with "
              + option
              + ": not a "
              + ROOT_FORMAT
              + " file of version "
              + VERSION);
    }
  }

  /** The {@code signedBaseline} of a root file, which only a client that connects needs. */
  static byte[] baseline(String option, String file) throws Failure {
    byte[] content = PolicyToolFiles.read(option, file);
    try {
      JsonObject json = PolicyToolFiles.document(content, ROOT_FORMAT, VERSION);
      return Base64.getDecoder().decode(PolicyToolFiles.text(json.get("signedBaseline")));
    } catch (IOException | RuntimeException e) {
      throw new Failure("the file given with " + option + " has no readable signedBaseline");
    }
  }

  private static int profile(JsonObject json) throws IOException {
    return Math.toIntExact(PolicyToolFiles.number(json.get("rootProfile")));
  }

  /** The keys of the key file have to be those of the root file given with --root. */
  static void requireKeysOfRoot(PolicySigning.RootKeys keys, PolicySigning.PublicRoot root)
      throws Failure {
    boolean same =
        keys.rootProfile() == root.rootProfile()
            && keys.publicKeys().size() == root.publicKeys().size();
    for (int i = 0; same && i < root.publicKeys().size(); i++) {
      same = Arrays.equals(keys.publicKeys().get(i), root.publicKeys().get(i));
    }
    if (!same) {
      throw new Failure("the keys are not those of the root file given with --root");
    }
  }
}
