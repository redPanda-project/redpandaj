package im.redpanda.crypto.policy;

/**
 * Another policy of an effective epoch has been seen (spec section 6.2, rule 3).
 *
 * @param epoch the epoch they share
 * @param proven whether all root signatures of the other one verified; if not, only its cheap
 *     signature is known to be valid
 */
public record Equivocation(long epoch, boolean proven) {}
