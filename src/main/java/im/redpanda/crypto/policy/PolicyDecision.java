package im.redpanda.crypto.policy;

/**
 * What became of a signed policy. Whether the effective policy changed is not told by it: compare
 * {@link PolicyService#current()} before and after.
 */
public enum PolicyDecision {
  /** Verified, newer than the effective policy, stored and in effect. */
  APPLIED,
  /** The signed bytes of the effective policy; its signatures are not looked at. */
  SAME,
  /** Larger than a limit of this build, in bytes or in the number of entries. */
  TOO_LARGE,
  /** Not protobuf, a value out of range or a list the form does not allow. */
  MALFORMED,
  /** The epoch is below the lowest one this build accepts. */
  BELOW_FLOOR,
  /** Made for another root profile than the one this build trusts. */
  WRONG_ROOT,
  LOWER_EPOCH,
  /**
   * Not below the effective policy as far as the sender could know, but overtaken: a newer policy
   * took effect or waits to be stored, or the stored one is unsupported and of this epoch or a
   * higher one. A policy of the effective epoch is not answered this way.
   */
  SUPERSEDED,
  /**
   * A second policy of one epoch: of the effective epoch with a valid cheap signature, or, fully
   * verified, of an epoch for which another one was taken meanwhile (pending, or stored and
   * unsupported). It does not take effect. For what is proven see {@link
   * PolicyService#equivocation()}.
   */
  EQUIVOCATION,
  /** Not one signature of the right length per algorithm of the root profile. */
  SIGNATURE_SHAPE,
  BAD_SIGNATURE,
  /** The store failed; nothing was applied. */
  NOT_STORED
}
