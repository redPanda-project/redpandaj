package im.redpanda.crypto.policy;

/**
 * What became of a signed policy. Whether the effective policy changed is not told by it: compare
 * {@link PolicyService#current()} before and after.
 *
 * <p>{@link #countsAgainstSender} is for a penalty held in memory only, never a persistent one: the
 * message that carries a policy does not authenticate who sent it.
 */
public enum PolicyDecision {
  /** Verified, newer than the effective policy, stored and in effect. */
  APPLIED(Blame.NEVER),
  /** The signed bytes of the effective policy; its signatures are not looked at. */
  SAME(Blame.NEVER),
  /** Larger than a limit of this build, in bytes or in the number of entries. */
  TOO_LARGE(Blame.NEVER),
  /** Not protobuf, a value out of range or a list the form does not allow. */
  MALFORMED(Blame.ALWAYS),
  /** The epoch is below the lowest one this build accepts. */
  BELOW_FLOOR(Blame.IF_HIGHER_CLAIMED),
  /** Made for another root profile than the one this build trusts. */
  WRONG_ROOT(Blame.NEVER),
  LOWER_EPOCH(Blame.IF_HIGHER_CLAIMED),
  /**
   * Not below the effective policy as far as the sender could know, but below another one: a newer
   * policy took effect or waits to be stored, or the stored one is newer and unsupported.
   */
  SUPERSEDED(Blame.NEVER),
  /**
   * Another policy of the effective epoch with a valid cheap signature; see {@link
   * PolicyService#equivocation()}. The effective policy stays.
   */
  EQUIVOCATION(Blame.NEVER),
  /** Not one signature of the right length per algorithm of the root profile. */
  SIGNATURE_SHAPE(Blame.ALWAYS),
  BAD_SIGNATURE(Blame.ALWAYS),
  /** The store failed; nothing was applied. */
  NOT_STORED(Blame.NEVER);

  private enum Blame {
    NEVER,
    IF_HIGHER_CLAIMED,
    ALWAYS
  }

  private final Blame blame;

  PolicyDecision(Blame blame) {
    this.blame = blame;
  }

  /**
   * Whether the sender of the policy is to blame.
   *
   * @param claimedHigherEpoch whether the sender had claimed a higher epoch than this node had
   */
  public boolean countsAgainstSender(boolean claimedHigherEpoch) {
    return blame == Blame.ALWAYS || blame == Blame.IF_HIGHER_CLAIMED && claimedHigherEpoch;
  }
}
