package im.redpanda.crypto.policy;

import java.util.Optional;

/**
 * What is known about other policies of an effective epoch, for the highest epoch one was seen of.
 * It bounds the full verifications they can cause. Thread safe.
 */
final class EquivocationWatch {

  static final int MAX_FULL_CHECKS_PER_EPOCH = 4;

  private long epoch;
  private int fullChecks;
  private boolean proven;

  /**
   * Records a policy whose cheap signature over other bytes of the epoch is valid.
   *
   * @return whether to verify it in full, which then counts against the budget of the epoch
   */
  synchronized boolean suspect(long suspected) {
    advance(suspected);
    if (suspected < epoch || proven || fullChecks == MAX_FULL_CHECKS_PER_EPOCH) {
      return false;
    }
    fullChecks++;
    return true;
  }

  /** Records a second, fully verified policy of the epoch. */
  synchronized void proven(long shared) {
    advance(shared);
    if (shared == epoch) {
      proven = true;
    }
  }

  private void advance(long seen) {
    if (seen > epoch) {
      epoch = seen;
      fullChecks = 0;
      proven = false;
    }
  }

  synchronized Optional<Equivocation> latest() {
    return epoch == 0 ? Optional.empty() : Optional.of(new Equivocation(epoch, proven));
  }
}
