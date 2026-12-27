package im.redpanda.crypto.suite;

/**
 * The registry limits of signed crypto policies (spec section 6); all of them positive.
 *
 * <p>A limit is never narrower than in an earlier release: a node keeps the policy it stored when
 * an older policy would otherwise replace it, but cannot use one that exceeds its limits. {@code
 * crypto-registry-published.txt} records every published value.
 *
 * @param maxSignedPolicyBytes largest {@code SignedPolicy}
 * @param maxRules most suite rules of a policy
 * @param maxSigSets most accepted signature sets of a policy
 * @param maxSigSetAlgorithms most algorithms of one signature set
 */
public record PolicyLimits(
    int maxSignedPolicyBytes, int maxRules, int maxSigSets, int maxSigSetAlgorithms) {

  public PolicyLimits {
    positive(maxSignedPolicyBytes, "maxSignedPolicyBytes");
    positive(maxRules, "maxRules");
    positive(maxSigSets, "maxSigSets");
    positive(maxSigSetAlgorithms, "maxSigSetAlgorithms");
  }

  private static void positive(int value, String name) {
    if (value <= 0) {
      throw new IllegalArgumentException(name + " must be positive: " + value);
    }
  }
}
