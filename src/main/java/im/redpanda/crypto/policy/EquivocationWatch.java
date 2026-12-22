package im.redpanda.crypto.policy;

import java.util.Optional;

/**
 * Bounds the work another policy of the effective epoch can cause: one full verification per epoch.
 * Thread safe. The effective epoch never decreases, so neither do the epochs kept here.
 */
final class EquivocationWatch {

  private long checked;
  private long found;

  /** Claims the one full verification of an epoch; false if it is spent. */
  synchronized boolean claim(long epoch) {
    if (epoch <= checked) {
      return false;
    }
    checked = epoch;
    return true;
  }

  synchronized void found(long epoch) {
    if (epoch > found) {
      found = epoch;
    }
  }

  synchronized boolean isFound(long epoch) {
    return found == epoch;
  }

  /** The latest one. */
  synchronized Optional<Equivocation> latest() {
    return found == 0 ? Optional.empty() : Optional.of(new Equivocation(found));
  }
}
