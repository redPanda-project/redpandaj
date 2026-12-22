package im.redpanda.updater;

import im.redpanda.core.NodePolicy;
import im.redpanda.core.PolicyRootFile;
import im.redpanda.crypto.policy.EmbeddedRoot;
import im.redpanda.crypto.policy.TrustedRoot;
import java.util.List;

/** Offends the rule that the updater knows nothing of the policy root. */
public final class PolicyRootReachFixture {

  List<Class<?>> reach(NodePolicy policy, TrustedRoot root) {
    policy.updateRequired();
    root.minPolicyEpoch();
    return List.of(PolicyRootFile.class, EmbeddedRoot.class);
  }
}
