package im.redpanda.crypto.policy;

/**
 * Two validly signed, different policies of one epoch have been seen (spec section 6.2, rule 3).
 *
 * @param epoch the epoch they share
 */
public record Equivocation(long epoch) {}
