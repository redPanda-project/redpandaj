package im.redpanda.crypto.policy;

import java.util.Optional;

/**
 * What is known about second policies of one epoch: the highest epoch one was seen of, whose full
 * verifications it bounds, and the highest epoch with a proof; a lower epoch is not kept beside it.
 * Thread safe.
 */
final class EquivocationWatch {

  static final int MAX_FULL_CHECKS_PER_EPOCH = 4;

  private long epoch;
  private int fullChecks;
  private long provenEpoch;

  /**
   * Records a policy whose cheap signature over other bytes of the epoch is valid.
   *
   * @return whether to verify it in full, which then counts against the budget of the epoch
   */
  synchronized boolean suspect(long suspected) {
    advance(suspected);
    if (suspected < epoch || provenEpoch == epoch || fullChecks == MAX_FULL_CHECKS_PER_EPOCH) {
      return false;
    }
    fullChecks++;
    return true;
  }

  /** Records a second, fully verified policy of the epoch. */
  synchronized void proven(long shared) {
    advance(shared);
    if (shared > provenEpoch) {
      provenEpoch = shared;
    }
  }

  private void advance(long seen) {
    if (seen > epoch) {
      epoch = seen;
      fullChecks = 0;
    }
  }

  synchronized Optional<Equivocation> latest() {
    return epoch == 0
        ? Optional.empty()
        : Optional.of(new Equivocation(epoch, provenEpoch == epoch));
  }

  /** The proof of the highest epoch; a later suspicion does not remove it. */
  synchronized Optional<Equivocation> lastProof() {
    return provenEpoch == 0 ? Optional.empty() : Optional.of(new Equivocation(provenEpoch, true));
  }
}
