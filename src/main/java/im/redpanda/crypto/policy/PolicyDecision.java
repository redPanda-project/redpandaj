package im.redpanda.crypto.policy;

/**
 * What became of a signed policy.
 *
 * <p>{@link #countsAgainstSender()} is for a penalty held in memory only, never a persistent one:
 * the message that carries a policy does not authenticate who sent it.
 */
public enum PolicyDecision {
  /** Verified, newer than the effective policy, stored and in effect. */
  APPLIED(false),
  /** The signed bytes of the effective policy; its signatures are not looked at. */
  SAME(false),
  TOO_LARGE(true),
  /** Not protobuf, a value out of range or a list the limits or the form do not allow. */
  MALFORMED(true),
  /** The epoch is below the lowest one this build accepts. */
  BELOW_FLOOR(true),
  /** Made for another root profile than the one this build trusts. */
  WRONG_ROOT(true),
  LOWER_EPOCH(true),
  /**
   * A second validly signed policy of the effective epoch, or any further one with a valid cheap
   * signature once that is proven. The effective policy stays.
   */
  EQUIVOCATION(false),
  /**
   * Another policy of the effective epoch, not checked in full because the one full check of this
   * epoch has been spent.
   */
  EQUIVOCATION_UNCHECKED(false),
  /** Not one signature of the right length per algorithm of the root profile. */
  SIGNATURE_SHAPE(true),
  BAD_SIGNATURE(true),
  /** The store failed; nothing was applied. */
  NOT_STORED(false);

  private final boolean countsAgainstSender;

  PolicyDecision(boolean countsAgainstSender) {
    this.countsAgainstSender = countsAgainstSender;
  }

  /** Whether the sender of the policy is to blame. */
  public boolean countsAgainstSender() {
    return countsAgainstSender;
  }
}
