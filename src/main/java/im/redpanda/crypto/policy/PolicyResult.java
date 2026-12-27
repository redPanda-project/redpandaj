package im.redpanda.crypto.policy;

/**
 * What became of a signed policy that was handed in.
 *
 * @param decision the judgement
 * @param epoch the epoch the policy states, 0 if it could not be read; not verified unless the
 *     decision says so
 */
public record PolicyResult(PolicyDecision decision, long epoch) {

  /**
   * Whether the sender of the policy is to blame. For a penalty held in memory only, never a
   * persistent one: the message that carries a policy does not authenticate who sent it.
   *
   * @param claimedEpoch the epoch the sender had announced before it delivered the policy, 0 if
   *     none; not what it stands at when the check ends
   */
  public boolean countsAgainstSender(long claimedEpoch) {
    if (decision == PolicyDecision.MALFORMED
        || decision == PolicyDecision.SIGNATURE_SHAPE
        || decision == PolicyDecision.BAD_SIGNATURE) {
      return true;
    }
    // an old policy is no fault. Refused for its age, it counts if a higher one had been
    // announced; SAME and SUPERSEDED never count, whatever was announced
    return (decision == PolicyDecision.LOWER_EPOCH || decision == PolicyDecision.BELOW_FLOOR)
        && claimedEpoch > epoch;
  }
}
