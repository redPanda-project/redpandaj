package im.redpanda.crypto.identity;

import im.redpanda.crypto.AlgId;
import java.util.List;

/**
 * Port: rule (c) of SPEC-crypto-agility §3.2, which operational signature sets the receiver's
 * policy accepts. The answer may change over time. {@link BundleVerifier} asks outside its monitor,
 * so an implementation may take a lock of its own.
 */
public interface SigSetPolicy {

  /** Whether a bundle whose {@code sig_keys} have these algorithms, ascending, is acceptable. */
  boolean acceptsSigSet(List<AlgId> algIds);

  /**
   * Accepts every set, for a caller to which only the signatures of the other side matter and not
   * what they are made with.
   */
  static SigSetPolicy any() {
    return algIds -> true;
  }
}
