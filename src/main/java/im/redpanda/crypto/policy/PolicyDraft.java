package im.redpanda.crypto.policy;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.Layer;
import im.redpanda.crypto.SuiteId;
import im.redpanda.crypto.suite.SignatureSet;
import im.redpanda.crypto.suite.Suite;
import im.redpanda.crypto.suite.SuiteRegistry;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * A policy before it is signed, naming suites and signature sets by their registry names. Every
 * suite a policy can choose must be named: one left out would be forbidden without anybody saying
 * so.
 *
 * @param epoch at least 1
 * @param rules preference within a layer is their order
 * @param signatureSets the accepted operational signature sets, preference order
 */
public record PolicyDraft(long epoch, List<Rule> rules, List<String> signatureSets) {

  /** Longest name an error message repeats; a longer one might be anything. */
  private static final int MAX_QUOTED = 24;

  /**
   * @param suite registry name of the suite
   * @param state name of a {@link SuiteState}
   * @param sunsetHint see {@link SuiteRule}
   */
  public record Rule(String suite, String state, long sunsetHint) {}

  public PolicyDraft {
    rules = List.copyOf(rules);
    signatureSets = List.copyOf(signatureSets);
  }

  /**
   * @throws IllegalArgumentException if a name or state is unknown or missing, a suite or set
   *     appears twice, or the result is not a policy a receiver decodes
   */
  public PolicyContent toContent(SuiteRegistry registry, int rootProfile, long issuedAt) {
    return toContent(registry, rootProfile, issuedAt, true);
  }

  /**
   * @param complete whether every selectable suite must be named; the built-in baseline, which a
   *     first policy is compared with, need not name the suites of a later registry
   */
  PolicyContent toContent(
      SuiteRegistry registry, int rootProfile, long issuedAt, boolean complete) {
    if (epoch < 1) {
      throw new IllegalArgumentException("the epoch must be at least 1");
    }
    Map<String, SuiteId> selectable = selectable(registry);
    List<SuiteRule> resolved = new ArrayList<>();
    List<String> named = new ArrayList<>();
    for (Rule rule : rules) {
      SuiteId id = selectable.get(rule.suite());
      if (id == null) {
        throw new IllegalArgumentException(
            isProtocol23(registry, rule.suite())
                ? "suite "
                    + quoted(rule.suite())
                    + " is the protocol 23 link; a policy does not"
                    + " choose it"
                : "unknown suite " + quoted(rule.suite()));
      }
      if (named.contains(rule.suite())) {
        throw new IllegalArgumentException("suite named twice: " + quoted(rule.suite()));
      }
      named.add(rule.suite());
      if (rule.sunsetHint() < 0) {
        throw new IllegalArgumentException("negative sunsetHint of suite " + quoted(rule.suite()));
      }
      resolved.add(new SuiteRule(id, state(rule), rule.sunsetHint()));
    }
    for (String name : selectable.keySet()) {
      if (complete && !named.contains(name)) {
        throw new IllegalArgumentException("no rule for suite " + quoted(name));
      }
    }
    return PolicyContent.encode(
        registry, rootProfile, epoch, issuedAt, resolved, resolveSets(registry));
  }

  private List<List<AlgId>> resolveSets(SuiteRegistry registry) {
    if (signatureSets.isEmpty()) {
      throw new IllegalArgumentException("no signature set");
    }
    List<List<AlgId>> sets = new ArrayList<>();
    for (String name : signatureSets) {
      SignatureSet set =
          registry
              .signatureSet(name)
              .orElseThrow(
                  () -> new IllegalArgumentException("unknown signature set " + quoted(name)));
      if (sets.contains(set.algIds())) {
        throw new IllegalArgumentException("signature set named twice: " + quoted(name));
      }
      sets.add(set.algIds());
    }
    return sets;
  }

  private static SuiteState state(Rule rule) {
    for (SuiteState state : SuiteState.values()) {
      if (state.name().equals(rule.state())) {
        return state;
      }
    }
    throw new IllegalArgumentException("missing or unknown state of suite " + quoted(rule.suite()));
  }

  /** The suites a policy chooses among, by name: all shipped ones but the protocol 23 link. */
  static Map<String, SuiteId> selectable(SuiteRegistry registry) {
    Map<String, SuiteId> suites = new LinkedHashMap<>();
    for (Suite suite : registry.suites()) {
      if (suite.layer() != Layer.LINK || registry.link(suite.id()).orElseThrow().usesKem()) {
        suites.put(suite.name(), suite.id());
      }
    }
    return suites;
  }

  private static boolean isProtocol23(SuiteRegistry registry, String name) {
    return registry.suites().stream().anyMatch(suite -> suite.name().equals(name));
  }

  /** The name in quotes, if it looks like a registry name. */
  private static String quoted(String name) {
    if (name == null || name.length() > MAX_QUOTED) {
      return "(not a registry name)";
    }
    for (int i = 0; i < name.length(); i++) {
      char c = name.charAt(i);
      boolean plain =
          (c >= 'a' && c <= 'z')
              || (c >= 'A' && c <= 'Z')
              || (c >= '0' && c <= '9')
              || c == '-'
              || c == '_';
      if (!plain) {
        return "(not a registry name)";
      }
    }
    return "'" + name + "'";
  }
}
