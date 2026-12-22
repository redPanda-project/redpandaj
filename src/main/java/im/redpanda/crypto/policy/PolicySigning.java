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
 * <p>A policy follows the one recorded as last signed with these keys, else the previous policy the
 * operator names, else it is the first. The transition rules compare it with that predecessor, a
 * first one with the built-in baseline.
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

  /**
   * What is to be signed, and after what.
   *
   * @param previous the signed policy the operator says this one follows
   * @param lastSigned the signed policy recorded as the last one signed with these keys
   * @param first the operator says that no policy came before
   * @param baseline the built-in draft
   * @param allowSignatureBreak node signature sets may stop accepting what was accepted before
   */
  public record Request(
      PolicyDraft draft,
      long issuedAt,
      Optional<byte[]> previous,
      Optional<byte[]> lastSigned,
      boolean first,
      PolicyDraft baseline,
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

  private record Loaded(
      RootSignatureSet algorithms, Map<AlgId, PrivateKey> secret, RootProfile root) {
    @Override
    public String toString() {
      return "Loaded[" + root + "]";
    }
  }

  private PolicySigning() {}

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
    Optional<PolicyContent> last =
        request
            .lastSigned()
            .map(
                wire ->
                    signedBy(registry, keys.root(), wire, "the policy recorded for these keys"));
    if (last.isPresent()) {
      byte[] again = request.draft().toContent(registry, profile, last.get().issuedAt()).bytes();
      if (Arrays.equals(again, last.get().bytes())) {
        return new Signed(request.lastSigned().orElseThrow(), List.of(), true);
      }
      if (request.first()) {
        throw new IllegalArgumentException(
            "--first is refused: these keys have already signed epoch " + last.get().epoch());
      }
      if (request.previous().isPresent()
          && !Arrays.equals(request.previous().get(), request.lastSigned().orElseThrow())) {
        throw new IllegalArgumentException(
            "the previous policy is not the one last signed with these keys, of epoch "
                + last.get().epoch());
      }
    } else if (request.previous().isEmpty() && !request.first()) {
      throw new IllegalArgumentException(
          "no policy is recorded for these keys: --previous or --first is needed");
    }
    Optional<PolicyContent> before =
        last.isPresent()
            ? last
            : request
                .previous()
                .map(wire -> signedBy(registry, keys.root(), wire, "the previous policy"));
    PolicyContent content = request.draft().toContent(registry, profile, request.issuedAt());
    List<String> warnings = new ArrayList<>();
    if (last.isEmpty()) {
      warnings.add(
          "no policy is recorded for these keys, so this tool cannot know what they have signed"
              + " before");
    }
    check(registry, keys.root().testnet(), content, before, request, warnings);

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
    return new Signed(wire, warnings, false);
  }

  /**
   * Whether the policy is signed by the root of these public keys.
   *
   * @throws IllegalArgumentException if the keys or the policy cannot be read
   */
  public static boolean verify(
      SuiteRegistry registry, int rootProfile, List<byte[]> publicKeys, byte[] signedPolicy) {
    RootProfile root;
    try {
      root = RootProfile.of(registry, rootProfile, publicKeys);
    } catch (InvalidKeyException e) {
      throw new IllegalArgumentException("not the public keys of root profile " + rootProfile);
    }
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

  private static Loaded load(SuiteRegistry registry, RootKeys rootKeys) {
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

  private static void check(
      SuiteRegistry registry,
      boolean testnet,
      PolicyContent content,
      Optional<PolicyContent> before,
      Request request,
      List<String> warnings) {
    checkEpoch(content, before);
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
   * A node runs the union of the sets of its policy. That union must stay acceptable, and no new
   * set may do without an algorithm that every set required.
   */
  private static void checkSignatureSets(
      SuiteRegistry registry,
      PolicyContent content,
      PolicyContent reference,
      String against,
      Request request,
      List<String> warnings) {
    List<AlgId> running = reference.sigSets().stream().flatMap(List::stream).distinct().toList();
    List<AlgId> required =
        running.stream()
            .filter(id -> reference.sigSets().stream().allMatch(set -> set.contains(id)))
            .toList();
    List<List<AlgId>> sets = content.sigSets();
    boolean accepted =
        sets.stream().anyMatch(running::containsAll)
            && running.stream().allMatch(id -> sets.stream().anyMatch(set -> set.contains(id)));
    if (accepted && sets.stream().allMatch(set -> set.containsAll(required))) {
      return;
    }
    String broken =
        "the node signature sets break with "
            + reference.sigSets().stream().map(set -> setName(registry, set)).toList()
            + " of "
            + against;
    if (!request.allowSignatureBreak()) {
      throw new IllegalArgumentException(
          broken + "; --allow-signature-break if an algorithm is meant to be dropped");
    }
    warnings.add(broken);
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
