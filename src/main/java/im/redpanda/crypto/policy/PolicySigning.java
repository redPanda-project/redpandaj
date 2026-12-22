package im.redpanda.crypto.policy;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.KeyPair;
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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * What the signing tool does with root keys, with the rules only the signer checks (spec section
 * 6.2); receivers do not. No message or exception of this class carries key material.
 */
public final class PolicySigning {

  /** Most suites of a layer that are {@code PREFERRED} or {@code ACTIVE}. */
  private static final int MAX_OFFERED_PER_LAYER = 3;

  /**
   * @param signedPolicy the wire bytes
   * @param warnings what the operator should know
   */
  public record Signed(byte[] signedPolicy, List<String> warnings) {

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

  private record Keys(
      RootSignatureSet algorithms, Map<AlgId, PrivateKey> secret, RootProfile root) {
    @Override
    public String toString() {
      return "Keys[" + root + "]";
    }
  }

  private PolicySigning() {}

  /**
   * Signs a draft. All rules are checked before anything is signed, and the result is verified with
   * the public keys that belong to the private ones.
   *
   * @param rootProfile the profile of the keys
   * @param privateKeys one encoded private key per algorithm of the profile, ascending
   * @param previous the signed policy this one follows, empty for the first one
   * @throws IllegalArgumentException if the keys, the draft or the previous policy are refused
   */
  public static Signed sign(
      SuiteRegistry registry,
      int rootProfile,
      List<byte[]> privateKeys,
      PolicyDraft draft,
      long issuedAt,
      Optional<byte[]> previous) {
    Keys keys = keys(registry, rootProfile, privateKeys);
    Optional<PolicyContent> before = previous.map(wire -> verified(registry, keys.root(), wire));
    PolicyContent content = draft.toContent(registry, rootProfile, issuedAt);
    check(registry, content, before);

    SignatureBlock block;
    try {
      block = keys.algorithms().sign(keys.secret(), RootPurpose.POLICY, content.bytes());
    } catch (InvalidKeyException e) {
      throw new IllegalArgumentException("a private key was refused while signing");
    }
    byte[] wire = PolicyEnvelope.encode(registry, content.bytes(), block);
    if (!keys.root().verify(RootPurpose.POLICY, content.bytes(), block)) {
      throw new IllegalStateException("the new signatures do not verify; nothing was signed");
    }
    List<String> warnings = new ArrayList<>();
    if (!keys.root().testnet()
        && content.rules().stream().anyMatch(rule -> rule.state() == SuiteState.EXPERIMENTAL)) {
      warnings.add("EXPERIMENTAL suites are never used under a root that is not a testnet root");
    }
    return new Signed(wire, warnings);
  }

  /**
   * Whether the policy is signed by the root these keys belong to.
   *
   * @throws IllegalArgumentException if the keys or the policy cannot be read
   */
  public static boolean verify(
      SuiteRegistry registry, int rootProfile, List<byte[]> privateKeys, byte[] signedPolicy) {
    RootProfile root = keys(registry, rootProfile, privateKeys).root();
    PolicyEnvelope envelope = envelope(registry, signedPolicy);
    return content(registry, envelope).rootProfile() == root.id()
        && root.verify(RootPurpose.POLICY, envelope.policy(), envelope.rootSigs());
  }

  /**
   * The content of a signed policy as lines of text; nothing is verified.
   *
   * @throws IllegalArgumentException if it cannot be read
   */
  public static List<String> describe(SuiteRegistry registry, byte[] signedPolicy) {
    PolicyContent content = content(registry, envelope(registry, signedPolicy));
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

  private static Keys keys(SuiteRegistry registry, int rootProfile, List<byte[]> privateKeys) {
    Objects.requireNonNull(privateKeys, "privateKeys");
    RootSignatureSet algorithms =
        registry
            .rootProfile(rootProfile)
            .orElseThrow(
                () -> new IllegalArgumentException("unknown root profile: " + rootProfile));
    // causes are not attached: a library message may quote a key
    try {
      Map<AlgId, KeyPair> pairs = algorithms.keyPairs(privateKeys);
      Map<AlgId, PrivateKey> secret = new LinkedHashMap<>();
      List<byte[]> publicKeys = new ArrayList<>();
      pairs.forEach(
          (algId, pair) -> {
            secret.put(algId, pair.privateKey());
            publicKeys.add(pair.publicKey().bytes());
          });
      return new Keys(algorithms, secret, RootProfile.of(registry, rootProfile, publicKeys));
    } catch (InvalidKeyException | RuntimeException e) {
      throw new IllegalArgumentException(
          "the private keys are not those of root profile "
              + rootProfile
              + " (one per algorithm, ascending by algorithm)");
    }
  }

  private static PolicyEnvelope envelope(SuiteRegistry registry, byte[] wire) {
    try {
      return PolicyEnvelope.decode(registry, wire);
    } catch (PolicyException e) {
      throw new IllegalArgumentException("not a signed policy: " + e.decision());
    }
  }

  private static PolicyContent content(SuiteRegistry registry, PolicyEnvelope envelope) {
    try {
      return PolicyContent.decode(registry, envelope.policy());
    } catch (PolicyException e) {
      throw new IllegalArgumentException("not a signed policy: " + e.decision());
    }
  }

  private static PolicyContent verified(SuiteRegistry registry, RootProfile root, byte[] wire) {
    PolicyEnvelope envelope = envelope(registry, wire);
    PolicyContent content = content(registry, envelope);
    if (content.rootProfile() != root.id()
        || !root.verify(RootPurpose.POLICY, envelope.policy(), envelope.rootSigs())) {
      throw new IllegalArgumentException("the previous policy is not signed by this root");
    }
    return content;
  }

  private static void check(
      SuiteRegistry registry, PolicyContent content, Optional<PolicyContent> before) {
    if (before.isPresent() && content.epoch() <= before.get().epoch()) {
      throw new IllegalArgumentException(
          "the epoch must be higher than that of the previous policy, " + before.get().epoch());
    }
    Map<SuiteId, String> names = names(registry);
    Map<String, SuiteId> selectable = PolicyDraft.selectable(registry);
    for (Layer layer : Layer.values()) {
      int offered = 0;
      for (SuiteId id : registry.shipped(layer)) {
        if (!selectable.containsValue(id)) {
          continue;
        }
        String name = names.get(id);
        SuiteState state = stateOf(content, id);
        if (state == SuiteState.ACTIVE || state == SuiteState.PREFERRED) {
          offered++;
        }
        if (layer == Layer.E2E && state == SuiteState.FORBIDDEN) {
          throw new IllegalArgumentException(
              "the E2E suite "
                  + name
                  + " must not be FORBIDDEN while channels cannot"
                  + " upgrade");
        }
        if (state == SuiteState.PREFERRED && before.isPresent()) {
          SuiteState previous = stateOf(before.get(), id);
          if (previous != SuiteState.ACTIVE && previous != SuiteState.PREFERRED) {
            throw new IllegalArgumentException(
                name + " becomes PREFERRED but was not ACTIVE or PREFERRED in the previous policy");
          }
        }
      }
      if (offered == 0) {
        throw new IllegalArgumentException("no " + layer + " suite is PREFERRED or ACTIVE");
      }
      if (offered > MAX_OFFERED_PER_LAYER) {
        throw new IllegalArgumentException(
            "more than " + MAX_OFFERED_PER_LAYER + " " + layer + " suites are PREFERRED or ACTIVE");
      }
    }
  }

  private static SuiteState stateOf(PolicyContent content, SuiteId suite) {
    return content.rules().stream()
        .filter(rule -> rule.suite().equals(suite))
        .map(SuiteRule::state)
        .findFirst()
        .orElse(SuiteState.FORBIDDEN);
  }
}
