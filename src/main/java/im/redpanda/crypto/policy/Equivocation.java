package im.redpanda.crypto.policy;

/**
 * Another policy of an effective epoch has been seen (spec section 6.2, rule 1).
 *
 * @param epoch the epoch they share
 * @param proven whether all root signatures of the other one verified; if not, only its cheap
 *     signature is known to be valid. That is no sign of a forgery: anybody who holds the other
 *     policy can use up the full checks of an epoch with mangled copies, so an operator has to hear
 *     of a suspicion as loudly as of a proof
 */
public record Equivocation(long epoch, boolean proven) {}
