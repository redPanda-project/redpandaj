package im.redpanda.core;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.crypto.policy.MemoryPolicyStore;
import im.redpanda.crypto.policy.PolicyService;
import im.redpanda.crypto.policy.TestPolicies;
import im.redpanda.crypto.policy.TestRoots;
import im.redpanda.ops.driver.SaveJobs;
import org.apache.logging.log4j.Level;
import org.junit.jupiter.api.Test;

class SaveJobsPolicyTest {

  @Test
  void thePeriodicSaveWritesAPolicyThatIsStillWaiting() {
    TestPolicies policies = new TestPolicies(TestRoots.TESTNET);
    MemoryPolicyStore store = new MemoryPolicyStore();
    PolicyService service =
        new PolicyService(TestPolicies.SUITES, policies.trusted(1, policies.signed(1)), store);
    ServerContext context = ServerContext.buildDefaultServerContext();
    context.setNodePolicy(TestNodePolicies.of(service));
    store.failSave = true;
    service.accept(policies.signed(3));
    store.failSave = false;

    try (PolicyTestSupport.LogCapture log = new PolicyTestSupport.LogCapture(NodePolicy.class)) {
      new SaveJobs(context).work();

      assertThat(log.at(Level.INFO)).contains("crypto policy epoch 3 applied");
    }
    assertThat(service.epoch()).isEqualTo(3);
  }
}
