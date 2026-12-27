package im.redpanda.crypto.policy;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.SuiteId;
import im.redpanda.crypto.proto.CryptoPolicy;
import im.redpanda.crypto.proto.CryptoProtoCodec;
import im.redpanda.crypto.proto.MalformedCryptoMessageException;
import im.redpanda.crypto.proto.SigSet;
import im.redpanda.crypto.suite.PolicyLimits;
import im.redpanda.crypto.suite.SuiteRegistry;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/**
 * The decoded {@code CryptoPolicy} together with its exact bytes, which are what the root signs.
 * Immutable.
 *
 * <p><b>Not verified.</b> Decoding checks the form only: no signature, not the epoch floor and not
 * whether the root profile is the one a build trusts. Ids of suites and algorithms that this build
 * does not know are kept.
 *
 * <p>The form is never relaxed while builds that check the old form are running: to them a policy
 * in a relaxed form is {@link PolicyDecision#MALFORMED}, which counts against whoever delivers it.
 */
public final class PolicyContent {

  private static final int MAX_ROOT_PROFILE = 0xFFFF;

  private final byte[] bytes;
  private final int rootProfile;
  private final long epoch;
  private final long issuedAt;
  private final List<SuiteRule> rules;
  private final List<List<AlgId>> sigSets;

  private PolicyContent(
      byte[] bytes, CryptoPolicy message, List<SuiteRule> rules, List<List<AlgId>> sigSets) {
    this.bytes = bytes;
    this.rootProfile = message.getRootProfile();
    this.epoch = message.getEpoch();
    this.issuedAt = message.getIssuedAt();
    this.rules = List.copyOf(rules);
    this.sigSets = List.copyOf(sigSets);
  }

  /**
   * Builds the bytes of a policy. Rules and signature sets keep their order; the algorithms within
   * a set may come in any order.
   *
   * @throws IllegalArgumentException if a receiver would not decode the result
   */
  public static PolicyContent encode(
      SuiteRegistry registry,
      int rootProfile,
      long epoch,
      long issuedAt,
      List<SuiteRule> rules,
      List<List<AlgId>> sigSets) {
    CryptoPolicy.Builder message =
        CryptoPolicy.newBuilder().setRootProfile(rootProfile).setEpoch(epoch).setIssuedAt(issuedAt);
    for (SuiteRule rule : rules) {
      message.addRules(
          im.redpanda.crypto.proto.SuiteRule.newBuilder()
              .setSuiteId(CryptoProtoCodec.wireValue(rule.suite()))
              .setState(rule.state().wire())
              .setSunsetHint(rule.sunsetHint()));
    }
    for (List<AlgId> set : sigSets) {
      SigSet.Builder entry = SigSet.newBuilder();
      set.stream()
          .map(CryptoProtoCodec::wireValue)
          .sorted(Comparator.naturalOrder())
          .forEach(entry::addAlgIds);
      message.addNodeSigSets(entry);
    }
    try {
      return decode(registry, message.build().toByteArray());
    } catch (PolicyException e) {
      throw new IllegalArgumentException(e.getMessage(), e);
    }
  }

  /** Reads the {@code policy} bytes of a signed policy. */
  public static PolicyContent decode(SuiteRegistry registry, byte[] bytes) throws PolicyException {
    if (bytes.length > registry.policyLimits().maxSignedPolicyBytes()) {
      throw new PolicyException(PolicyDecision.TOO_LARGE);
    }
    byte[] copy = bytes.clone();
    return of(registry.policyLimits(), parse(copy), copy);
  }

  /** The protobuf only, so that epoch and root profile can be judged before anything else. */
  static CryptoPolicy parse(byte[] bytes) throws PolicyException {
    try {
      return CryptoProtoCodec.parseCryptoPolicy(bytes);
    } catch (MalformedCryptoMessageException e) {
      throw new PolicyException(PolicyDecision.MALFORMED, e);
    }
  }

  /** The content of a parsed message; {@code bytes} are kept, not copied. */
  static PolicyContent of(PolicyLimits limits, CryptoPolicy message, byte[] bytes)
      throws PolicyException {
    // uint32 and uint64 on the wire: large values are negative here
    if (message.getRootProfile() <= 0
        || message.getRootProfile() > MAX_ROOT_PROFILE
        || message.getEpoch() <= 0
        || message.getIssuedAt() < 0
        || message.getNodeSigSetsCount() == 0) {
      throw new PolicyException(PolicyDecision.MALFORMED);
    }
    if (message.getRulesCount() > limits.maxRules()
        || message.getNodeSigSetsCount() > limits.maxSigSets()) {
      throw new PolicyException(PolicyDecision.TOO_LARGE);
    }
    try {
      return new PolicyContent(
          bytes,
          message,
          rules(message.getRulesList()),
          sigSets(limits, message.getNodeSigSetsList()));
    } catch (MalformedCryptoMessageException e) {
      throw new PolicyException(PolicyDecision.MALFORMED, e);
    }
  }

  private static List<SuiteRule> rules(List<im.redpanda.crypto.proto.SuiteRule> entries)
      throws PolicyException, MalformedCryptoMessageException {
    List<SuiteRule> rules = new ArrayList<>();
    List<SuiteId> named = new ArrayList<>();
    for (im.redpanda.crypto.proto.SuiteRule entry : entries) {
      SuiteId suite = CryptoProtoCodec.suiteId(entry.getSuiteId());
      if (named.contains(suite)) {
        throw new PolicyException(PolicyDecision.MALFORMED);
      }
      named.add(suite);
      rules.add(
          new SuiteRule(suite, SuiteState.fromWire(entry.getStateValue()), entry.getSunsetHint()));
    }
    return rules;
  }

  private static List<List<AlgId>> sigSets(PolicyLimits limits, List<SigSet> entries)
      throws PolicyException, MalformedCryptoMessageException {
    List<List<AlgId>> sets = new ArrayList<>();
    for (SigSet entry : entries) {
      if (entry.getAlgIdsCount() == 0) {
        throw new PolicyException(PolicyDecision.MALFORMED);
      }
      if (entry.getAlgIdsCount() > limits.maxSigSetAlgorithms()) {
        throw new PolicyException(PolicyDecision.TOO_LARGE);
      }
      List<AlgId> set = new ArrayList<>();
      int previous = -1;
      for (int value : entry.getAlgIdsList()) {
        AlgId algId = CryptoProtoCodec.algId(value);
        if (value <= previous) {
          throw new PolicyException(PolicyDecision.MALFORMED);
        }
        previous = value;
        set.add(algId);
      }
      sets.add(List.copyOf(set));
    }
    return sets;
  }

  /** A copy of the exact {@code policy} bytes: what the root signs. */
  public byte[] bytes() {
    return bytes.clone();
  }

  /** 1..0xFFFF. */
  public int rootProfile() {
    return rootProfile;
  }

  /** At least 1. */
  public long epoch() {
    return epoch;
  }

  /** Unix seconds, information only. */
  public long issuedAt() {
    return issuedAt;
  }

  /** In the order of the policy, one per suite. */
  public List<SuiteRule> rules() {
    return rules;
  }

  /** The accepted operational signature sets, preference order, each ascending; at least one. */
  public List<List<AlgId>> sigSets() {
    return sigSets;
  }
}
