package im.redpanda.crypto.suite;

/**
 * The registry limits of signed crypto policies (spec section 6); all of them positive.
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
