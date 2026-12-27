package im.redpanda.crypto.identity;

import im.redpanda.crypto.SuiteId;
import java.util.List;

/** Port: what the policy in effect demands of the node's own key bundle. */
public interface OwnBundlePolicy {

  /** The demand of the policy in effect now, as one fixed state. Never blocks. */
  Demand current();

  /**
   * What one policy demands.
   *
   * @param policy tells one applied policy from the next: a new instance per applied policy
   * @param epoch the epoch of that policy
   * @param sigSets which operational signature sets it accepts
   * @param onionSuites the ONION suites it accepts, best first
   */
  record Demand(Object policy, long epoch, SigSetPolicy sigSets, List<SuiteId> onionSuites) {}
}
