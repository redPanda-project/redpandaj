package im.redpanda.crypto.policy;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.Layer;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.SignatureBlock;
import im.redpanda.crypto.SuiteId;
import im.redpanda.crypto.suite.RootPurpose;
import im.redpanda.crypto.suite.RootSignatureSet;
import im.redpanda.crypto.suite.SignatureSet;
import im.redpanda.crypto.suite.Suite;
import im.redpanda.crypto.suite.SuiteRegistry;
import java.security.InvalidKeyException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * What the signing tool does with root keys, with the rules only the signer checks (spec section
 * 6.2); receivers do not. No message or exception of this class carries key material.
 *
 * <p>The epoch of a policy rises above that of the one recorded as last signed with these keys. The
 * transition rules compare it with the previous policy the operator names, which may be older than
 * the recorded one, else with the recorded one, else with the built-in baseline; a previous policy
 * of the recorded epoch that differs from the recorded one adds to it instead of replacing it. A
 * repeated run checks the recorded policy against a named previous one too, and is refused if that
 * is another one of the recorded epoch. While nothing is recorded, the previous policy may be of
 * another root.
 */
public final class PolicySigning {

  /** Most suites of a layer that a node offers. */
  private static final int MAX_OFFERED_PER_LAYER = 3;

  /** How far one policy may raise the epoch; an epoch can never be taken back. */
  private static final long MAX_EPOCH_STEP = 1000;

  /** Highest epoch of a first policy. */
  private static final long MAX_FIRST_EPOCH = 1_000_000;

  /**
   * The keys of a root: one encoded key per algorithm of the profile, ascending by algorithm.
   *
   * @param publicKeys those the private keys are expected to have
   */
  public record RootKeys(int rootProfile, List<byte[]> privateKeys, List<byte[]> publicKeys) {

    public RootKeys {
      privateKeys = List.copyOf(privateKeys);
      publicKeys = List.copyOf(publicKeys);
    }

    @Override
    public String toString() {
      return "RootKeys[" + rootProfile + "]";
    }
  }

  /** The public keys of a root, ascending by algorithm. */
  public record PublicRoot(int rootProfile, List<byte[]> publicKeys) {

    public PublicRoot {
      publicKeys = List.copyOf(publicKeys);
    }
  }

  /**
   * What is to be signed, and after what.
   *
   * @param previous the signed policy the operator says nodes have; refused unless signed by the
   *     root of the keys, or by {@code previousRoot}
   * @param previousRoot the root of {@code previous} if it is not that of the keys
   * @param lastSigned the signed policy recorded as the last one signed with these keys
   * @param first the operator says that no policy came before
   * @param baseline the built-in draft
   * @param minEpoch the lowest epoch the builds with this root accept, 0 if not known
   * @param allowReserveSet a weaker node signature set may be accepted beside the earlier ones
   * @param allowSignatureBreak a node signature set may stop being accepted
   */
  public record Request(
      PolicyDraft draft,
      long issuedAt,
      Optional<byte[]> previous,
      Optional<PublicRoot> previousRoot,
      Optional<byte[]> lastSigned,
      boolean first,
      PolicyDraft baseline,
      long minEpoch,
      boolean allowReserveSet,
      boolean allowSignatureBreak) {}

  /**
   * @param signedPolicy the wire bytes
   * @param warnings what the operator should know
   * @param alreadySigned these are the bytes of an earlier run, nothing was signed
   */
  public record Signed(byte[] signedPolicy, List<String> warnings, boolean alreadySigned) {

    public Signed {
      signedPolicy = signedPolicy.clone();
      warnings = List.copyOf(warnings);
    }

    /** A copy. */
    @Override
    public byte[] signedPolicy() {
      return signedPolicy.clone();
    }
  }

  /** The keys of a key file, checked against each other. */
  record Loaded(RootSignatureSet algorithms, Map<AlgId, PrivateKey> secret, RootProfile root) {
    @Override
    public String toString() {
      return "Loaded[" + root + "]";
    }
  }

  private PolicySigning() {}

  /**
   * Checks the key file alone, before anything is done in the name of its public keys.
   *
   * @throws IllegalArgumentException if the private keys are not those of the profile and of the
   *     public keys
   */
  public static void requireKeys(SuiteRegistry registry, RootKeys rootKeys) {
    load(registry, rootKeys);
  }

  /**
   * Signs a draft. All rules are checked before anything is signed, and the result is verified with
   * the public keys. A draft that says what the last signed policy says, whenever it was issued,
   * yields that policy again. The caller records the result before it hands it out.
   *
   * @throws IllegalArgumentException if the keys, the draft or an earlier policy are refused
   */
  public static Signed sign(SuiteRegistry registry, RootKeys rootKeys, Request request) {
    Loaded keys = load(registry, rootKeys);
    int profile = keys.root().id();
    if (request.draft().epoch() < request.minEpoch()) {
      throw new IllegalArgumentException(
          "the epoch is below the minPolicyEpoch of the root, " + request.minEpoch());
    }
    RootProfile signer =
        request.previousRoot().map(other -> root(registry, other)).orElse(keys.root());
    // named by the operator, so it has to hold, whether or not the run ends up comparing with it
    Optional<PolicyContent> previous =
        request.previous().map(wire -> signedBy(registry, signer, wire, "the previous policy"));
    Optional<PolicyContent> last =
        request
            .lastSigned()
            .map(
                wire ->
                    signedBy(registry, keys.root(), wire, "the policy recorded for these keys"));
    if (last.isPresent()) {
      byte[] again = request.draft().toContent(registry, profile, last.get().issuedAt()).bytes();
      if (Arrays.equals(again, last.get().bytes())) {
        // handing it out beside the other one would split the network
        if (previous.filter(given -> twins(given, last.get())).isPresent()) {
          throw new IllegalArgumentException(twoOfAnEpoch(last.get().epoch()));
        }
        List<String> warnings = new ArrayList<>();
        // what the operator says nodes have binds a repeated run as well; the epoch rule does not
        if (previous.filter(given -> !Arrays.equals(given.bytes(), again)).isPresent()) {
          check(registry, keys.root().testnet(), last.get(), previous, request, warnings);
        }
        return new Signed(request.lastSigned().orElseThrow(), warnings, true);
      }
      if (request.first()) {
        throw new IllegalArgumentException(
            "--first is refused: these keys have already signed epoch " + last.get().epoch());
      }
      if (request.previousRoot().isPresent()) {
        throw new IllegalArgumentException(
            "--previous-root is refused: these keys have already signed epoch "
                + last.get().epoch());
      }
    } else if (request.previous().isEmpty() && !request.first()) {
      throw new IllegalArgumentException(
          "no policy is recorded for these keys. If they have signed before, restore their log"
              + " (--log names its directory); only else use --previous or --first");
    }
    PolicyContent content = request.draft().toContent(registry, profile, request.issuedAt());
    List<String> warnings = new ArrayList<>();
    Optional<PolicyContent> before =
        last.isPresent()
            ? Optional.of(distributed(last.get(), previous, warnings))
            : unrecorded(previous, request.first(), warnings);
    checkEpoch(content, last.or(() -> before));
    check(registry, keys.root().testnet(), content, before, request, warnings);
    // with two policies of the recorded epoch, nodes may have either
    if (previous.isPresent() && last.filter(given -> twins(previous.get(), given)).isPresent()) {
      check(registry, keys.root().testnet(), content, last, request, warnings);
    }

    SignatureBlock block;
    try {
      block = keys.algorithms().sign(keys.secret(), RootPurpose.POLICY, content.bytes());
    } catch (InvalidKeyException | RuntimeException e) {
      throw new IllegalArgumentException("a private key was refused while signing");
    }
    byte[] wire = PolicyEnvelope.encode(registry, content.bytes(), block);
    if (!keys.root().verify(RootPurpose.POLICY, content.bytes(), block)) {
      throw new IllegalArgumentException("the new signatures do not verify; nothing was signed");
    }
    return new Signed(wire, warnings.stream().distinct().toList(), false);
  }

  /**
   * The epoch of a policy signed by the root of these public keys, 0 if it is not such a policy.
   *
   * @throws IllegalArgumentException if the keys are not those of the profile
   */
  public static long signedEpoch(
      SuiteRegistry registry, PublicRoot publicRoot, byte[] signedPolicy) {
    Optional<PolicyContent> content =
        ifSignedBy(registry, root(registry, publicRoot), signedPolicy);
    return content.isPresent() ? content.get().epoch() : 0;
  }

  /**
   * The view of a policy signed by the root of these public keys, as a node with that root applies
   * it: {@link AppliedPolicy#signedPolicy()} are the bytes such a node passes on, encoded anew.
   * Empty if it is not such a policy.
   *
   * @throws IllegalArgumentException if the keys are not those of the root profile
   */
  public static Optional<AppliedPolicy> view(
      SuiteRegistry registry, PublicRoot publicRoot, byte[] signedPolicy) {
    RootProfile root = root(registry, publicRoot);
    try {
      PolicyEnvelope envelope = envelope(registry, signedPolicy, "the policy");
      PolicyContent content = content(registry, envelope, "the policy");
      if (content.rootProfile() != root.id()
          || !root.verify(RootPurpose.POLICY, envelope.policy(), envelope.rootSigs())) {
        return Optional.empty();
      }
      byte[] encoded = PolicyEnvelope.encode(registry, content.bytes(), envelope.rootSigs());
      return Optional.of(new AppliedPolicy(registry, content, encoded, root.testnet()));
    } catch (IllegalArgumentException e) {
      return Optional.empty();
    }
  }

  /**
   * Whether the policy is signed by the root of these public keys.
   *
   * @throws IllegalArgumentException if the keys or the policy cannot be read
   */
  public static boolean verify(
      SuiteRegistry registry, int rootProfile, List<byte[]> publicKeys, byte[] signedPolicy) {
    RootProfile root = root(registry, new PublicRoot(rootProfile, publicKeys));
    PolicyEnvelope envelope = envelope(registry, signedPolicy, "the file");
    return content(registry, envelope, "the file").rootProfile() == root.id()
        && root.verify(RootPurpose.POLICY, envelope.policy(), envelope.rootSigs());
  }

  /**
   * The content of a signed policy as lines of text; nothing is verified.
   *
   * @throws IllegalArgumentException if it cannot be read
   */
  public static List<String> describe(SuiteRegistry registry, byte[] signedPolicy) {
    PolicyContent content =
        content(registry, envelope(registry, signedPolicy, "the file"), "the file");
    Map<SuiteId, String> names = names(registry);
    List<String> lines = new ArrayList<>();
    String profile =
        registry.rootProfile(content.rootProfile()).map(RootSignatureSet::name).orElse("unknown");
    lines.add("root profile: " + content.rootProfile() + " (" + profile + ")");
    lines.add("epoch: " + content.epoch());
    lines.add("issued at (unix seconds): " + content.issuedAt());
    lines.add("rules:");
    for (SuiteRule rule : content.rules()) {
      String name = names.getOrDefault(rule.suite(), "unknown suite " + rule.suite());
      String hint = rule.sunsetHint() == 0 ? "" : " sunsetHint=" + rule.sunsetHint();
      lines.add("  " + name + " " + rule.state() + hint);
    }
    lines.add("node signature sets:");
    for (List<AlgId> set : content.sigSets()) {
      lines.add("  " + setName(registry, set));
    }
    return lines;
  }

  private static String setName(SuiteRegistry registry, List<AlgId> algIds) {
    for (String name : List.of("S-C", "S-H")) {
      Optional<SignatureSet> set = registry.signatureSet(name);
      if (set.isPresent() && set.get().algIds().equals(algIds)) {
        return name;
      }
    }
    return "unknown set " + algIds;
  }

  private static Map<SuiteId, String> names(SuiteRegistry registry) {
    Map<SuiteId, String> names = new LinkedHashMap<>();
    for (Suite suite : registry.suites()) {
      names.put(suite.id(), suite.name());
    }
    return names;
  }

  static Loaded load(SuiteRegistry registry, RootKeys rootKeys) {
    int rootProfile = rootKeys.rootProfile();
    RootSignatureSet algorithms =
        registry
            .rootProfile(rootProfile)
            .orElseThrow(
                () -> new IllegalArgumentException("unknown root profile: " + rootProfile));
    Map<AlgId, PrivateKey> secret = new LinkedHashMap<>();
    List<byte[]> derived = new ArrayList<>();
    // causes are not attached: a library message may quote a key
    try {
      algorithms
          .keyPairs(rootKeys.privateKeys())
          .forEach(
              (algId, pair) -> {
                secret.put(algId, pair.privateKey());
                derived.add(pair.publicKey().bytes());
              });
    } catch (InvalidKeyException | RuntimeException e) {
      throw new IllegalArgumentException(
          "the private keys are not those of root profile "
              + rootProfile
              + " (one per algorithm, ascending by algorithm)");
    }
    List<byte[]> expected = rootKeys.publicKeys();
    boolean same = derived.size() == expected.size();
    for (int i = 0; same && i < derived.size(); i++) {
      same = Arrays.equals(derived.get(i), expected.get(i));
    }
    if (!same) {
      throw new IllegalArgumentException(
          "the public keys of the key file do not belong to its private keys");
    }
    try {
      return new Loaded(algorithms, secret, RootProfile.of(registry, rootProfile, derived));
    } catch (InvalidKeyException e) {
      throw new IllegalArgumentException("not the keys of root profile " + rootProfile);
    }
  }

  private static PolicyEnvelope envelope(SuiteRegistry registry, byte[] wire, String what) {
    try {
      return PolicyEnvelope.decode(registry, wire);
    } catch (PolicyException e) {
      throw new IllegalArgumentException(what + " is not a signed policy: " + e.decision());
    }
  }

  private static PolicyContent content(
      SuiteRegistry registry, PolicyEnvelope envelope, String what) {
    try {
      return PolicyContent.decode(registry, envelope.policy());
    } catch (PolicyException e) {
      throw new IllegalArgumentException(what + " is not a signed policy: " + e.decision());
    }
  }

  private static PolicyContent signedBy(
      SuiteRegistry registry, RootProfile root, byte[] wire, String what) {
    PolicyEnvelope envelope = envelope(registry, wire, what);
    PolicyContent content = content(registry, envelope, what);
    if (content.rootProfile() != root.id()
        || !root.verify(RootPurpose.POLICY, envelope.policy(), envelope.rootSigs())) {
      throw new IllegalArgumentException(what + " is not signed by this root");
    }
    return content;
  }

  private static RootProfile root(SuiteRegistry registry, PublicRoot publicRoot) {
    try {
      return RootProfile.of(registry, publicRoot.rootProfile(), publicRoot.publicKeys());
    } catch (InvalidKeyException e) {
      throw new IllegalArgumentException(
          "not the public keys of root profile " + publicRoot.rootProfile());
    }
  }

  private static Optional<PolicyContent> ifSignedBy(
      SuiteRegistry registry, RootProfile root, byte[] wire) {
    try {
      return Optional.of(signedBy(registry, root, wire, "the policy"));
    } catch (IllegalArgumentException e) {
      return Optional.empty();
    }
  }

  /**
   * What the transition rules compare with while a policy is recorded: the one nodes have, as far
   * as the operator names it, else the recorded one.
   */
  private static PolicyContent distributed(
      PolicyContent last, Optional<PolicyContent> given, List<String> warnings) {
    if (given.isEmpty()) {
      warnings.add(
          "checked against the recorded policy of epoch "
              + last.epoch()
              + "; it must have been distributed");
      return last;
    }
    long epoch = given.get().epoch();
    if (epoch > last.epoch()) {
      throw new IllegalArgumentException("the record is older than the previous policy");
    }
    if (epoch < last.epoch()) {
      warnings.add(
          "checked against the previous policy of epoch "
              + epoch
              + "; what was signed after it, up to epoch "
              + last.epoch()
              + ", must never be distributed");
    } else if (twins(given.get(), last)) {
      warnings.add(twoOfAnEpoch(epoch));
    }
    return given.get();
  }

  private static boolean twins(PolicyContent one, PolicyContent other) {
    return one.epoch() == other.epoch() && !Arrays.equals(one.bytes(), other.bytes());
  }

  private static String twoOfAnEpoch(long epoch) {
    return "these keys have signed two different policies of epoch "
        + epoch
        + "; a higher epoch has to be distributed";
  }

  /** The predecessor while nothing is recorded, empty for a first policy. */
  private static Optional<PolicyContent> unrecorded(
      Optional<PolicyContent> previous, boolean first, List<String> warnings) {
    warnings.add(
        "no policy is recorded for these keys, so this tool cannot know what they have signed"
            + " before");
    if (first) {
      warnings.add("--first: what was signed under an earlier root is not checked");
    }
    return previous;
  }

  private static void check(
      SuiteRegistry registry,
      boolean testnet,
      PolicyContent content,
      Optional<PolicyContent> before,
      Request request,
      List<String> warnings) {
    PolicyContent reference =
        before.orElseGet(
            () -> request.baseline().toContent(registry, content.rootProfile(), 0, false));
    String against = before.isPresent() ? "the previous policy" : "the built-in baseline";
    Map<SuiteId, String> names = names(registry);
    Map<String, SuiteId> selectable = PolicyDraft.selectable(registry);
    for (Layer layer : Layer.values()) {
      List<SuiteId> suites =
          registry.shipped(layer).stream().filter(selectable::containsValue).toList();
      checkLayer(layer, suites, testnet, content, names);
      Optional<SuiteId> first =
          first(content, suites, SuiteState.PREFERRED)
              .or(() -> first(content, suites, SuiteState.ACTIVE));
      for (SuiteId id : suites) {
        boolean preferred = stateOf(content, id) == SuiteState.PREFERRED;
        if ((preferred || first.filter(id::equals).isPresent()) && !inUse(stateOf(reference, id))) {
          throw new IllegalArgumentException(
              names.get(id)
                  + (preferred ? " becomes PREFERRED" : " becomes the first " + layer + " suite")
                  + " but was not ACTIVE or PREFERRED in "
                  + against);
        }
      }
    }
    checkSignatureSets(registry, content, reference, against, request, warnings);
    if (!testnet
        && content.rules().stream().anyMatch(rule -> rule.state() == SuiteState.EXPERIMENTAL)) {
      warnings.add("EXPERIMENTAL suites are never used under a root that is not a testnet root");
    }
    if (content.rules().stream()
        .anyMatch(rule -> rule.sunsetHint() != 0 && rule.state() != SuiteState.SUNSET)) {
      warnings.add("a sunsetHint on a suite that is not SUNSET");
    }
    if (before.filter(previous -> content.issuedAt() < previous.issuedAt()).isPresent()) {
      warnings.add("issued before the previous policy; check the clock");
    }
  }

  private static void checkEpoch(PolicyContent content, Optional<PolicyContent> before) {
    if (before.isEmpty()) {
      if (content.epoch() > MAX_FIRST_EPOCH) {
        throw new IllegalArgumentException(
            "the epoch of a first policy is at most " + MAX_FIRST_EPOCH);
      }
      return;
    }
    long previous = before.get().epoch();
    if (content.epoch() <= previous) {
      throw new IllegalArgumentException(
          "the epoch must be higher than that of the previous policy, " + previous);
    }
    if (content.epoch() - previous > MAX_EPOCH_STEP) {
      throw new IllegalArgumentException(
          "the epoch is at most " + MAX_EPOCH_STEP + " above the previous one, " + previous);
    }
  }

  private static void checkLayer(
      Layer layer,
      List<SuiteId> suites,
      boolean testnet,
      PolicyContent content,
      Map<SuiteId, String> names) {
    int used = 0;
    int offered = 0;
    for (SuiteId id : suites) {
      SuiteState state = stateOf(content, id);
      if (inUse(state)) {
        used++;
      }
      if (inUse(state) || testnet && state == SuiteState.EXPERIMENTAL) {
        offered++;
      }
      if (layer == Layer.E2E && state == SuiteState.FORBIDDEN) {
        throw new IllegalArgumentException(
            "the E2E suite "
                + names.get(id)
                + " must not be FORBIDDEN while channels cannot upgrade");
      }
    }
    if (used == 0) {
      throw new IllegalArgumentException("no " + layer + " suite is PREFERRED or ACTIVE");
    }
    if (offered > MAX_OFFERED_PER_LAYER) {
      throw new IllegalArgumentException(
          "more than "
              + MAX_OFFERED_PER_LAYER
              + " "
              + layer
              + " suites are PREFERRED, ACTIVE or, under a testnet root, EXPERIMENTAL");
    }
  }

  /**
   * Two things need the operator's word: a set of the predecessor that is not accepted any more,
   * and a new set that does without an algorithm every earlier set required.
   */
  private static void checkSignatureSets(
      SuiteRegistry registry,
      PolicyContent content,
      PolicyContent reference,
      String against,
      Request request,
      List<String> warnings) {
    List<List<AlgId>> earlier = reference.sigSets();
    List<List<AlgId>> sets = content.sigSets();
    List<AlgId> required =
        earlier.stream()
            .flatMap(List::stream)
            .filter(id -> earlier.stream().allMatch(set -> set.contains(id)))
            .toList();
    List<String> consequences = new ArrayList<>();
    for (List<AlgId> set : earlier) {
      if (!accepted(sets, set)) {
        consequences.add("every bundle signed with " + setName(registry, set) + " is rejected");
      }
    }
    boolean rejects = !consequences.isEmpty();
    for (List<AlgId> set : sets) {
      if (!set.containsAll(required)) {
        consequences.add("bundles signed with " + setName(registry, set) + " alone are accepted");
      }
    }
    if (consequences.isEmpty()) {
      return;
    }
    String consequence = "compared with " + against + ", " + String.join(" and ", consequences);
    if (rejects && !request.allowSignatureBreak()) {
      throw new IllegalArgumentException(
          consequence + "; --allow-signature-break if that is meant");
    }
    if (!rejects && !request.allowReserveSet()) {
      throw new IllegalArgumentException(consequence + "; --allow-reserve-set if that is meant");
    }
    warnings.add(consequence);
  }

  /** As {@link AppliedPolicy#acceptsSigSet}. */
  private static boolean accepted(List<List<AlgId>> sets, List<AlgId> signed) {
    return sets.stream().anyMatch(signed::containsAll)
        && signed.stream().allMatch(id -> sets.stream().anyMatch(set -> set.contains(id)));
  }

  private static Optional<SuiteId> first(
      PolicyContent content, List<SuiteId> suites, SuiteState state) {
    return content.rules().stream()
        .filter(rule -> rule.state() == state && suites.contains(rule.suite()))
        .map(SuiteRule::suite)
        .findFirst();
  }

  private static boolean inUse(SuiteState state) {
    return state == SuiteState.ACTIVE || state == SuiteState.PREFERRED;
  }

  private static SuiteState stateOf(PolicyContent content, SuiteId suite) {
    return content.rules().stream()
        .filter(rule -> rule.suite().equals(suite))
        .map(SuiteRule::state)
        .findFirst()
        .orElse(SuiteState.FORBIDDEN);
  }
}
