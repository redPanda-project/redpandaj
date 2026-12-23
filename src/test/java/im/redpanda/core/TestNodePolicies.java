package im.redpanda.core;

import im.redpanda.crypto.policy.PolicyService;

/** A node policy over a policy service of a test. */
public final class TestNodePolicies {

  private TestNodePolicies() {}

  public static NodePolicy of(PolicyService service) {
    return new NodePolicy(service);
  }
}
