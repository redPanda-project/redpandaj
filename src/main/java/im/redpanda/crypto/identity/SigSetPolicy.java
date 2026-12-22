package im.redpanda.crypto.identity;

import im.redpanda.crypto.AlgId;
import java.util.List;

/**
 * Port: rule (c) of SPEC-crypto-agility §3.2, which operational signature sets the receiver's
 * policy accepts. The answer may change over time. {@link BundleVerifier} also asks while it holds
 * its monitor: an implementation answers at once and does not call back into it.
 */
public interface SigSetPolicy {

  /** Whether a bundle whose {@code sig_keys} have these algorithms, ascending, is acceptable. */
  boolean acceptsSigSet(List<AlgId> algIds);
}
