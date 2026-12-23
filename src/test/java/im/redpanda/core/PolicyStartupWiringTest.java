package im.redpanda.core;

import static im.redpanda.core.PolicyTestSupport.rootJson;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assumptions.assumeThat;

import im.redpanda.core.PolicyTestSupport.LogCapture;
import im.redpanda.crypto.policy.EmbeddedRoot;
import im.redpanda.crypto.policy.PolicyEnvelope;
import im.redpanda.crypto.policy.TestPolicies;
import im.redpanda.crypto.policy.TestRoots;
import im.redpanda.crypto.provider.bc.BcAlgorithmProvider;
import im.redpanda.crypto.suite.Protocol24Suites;
import im.redpanda.crypto.suite.RootPurpose;
import im.redpanda.ops.Settings;
import im.redpanda.testutil.IsolatedNodeClasses;
import java.io.File;
import java.nio.file.Path;
import org.apache.logging.log4j.Level;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The public start of the policy with its real parts. A second copy of the node's classes reads the
 * settings anew, so that the test root property takes effect. SLH-DSA is real here.
 */
class PolicyStartupWiringTest {

  private static final int PORT = 4714;

  @TempDir Path temp;

  /** Runs in the copy. */
  static boolean startWithTheSwitchOn() {
    ServerContext context = new ServerContext();
    context.setPort(PORT);
    context.setProtocol24(true);
    PolicyStartup.start(context);
    return context.getNodePolicy() != null;
  }

  @Test
  void theTestRootOfThePropertyIsUsedWithThePolicyFileInTheSaveDirectory() throws Throwable {
    assumeThat(Settings.TEST_ROOT).isNull();
    // a build with a root of its own takes no test root
    assumeThat(EmbeddedRoot.ACTIVE).isFalse();
    TestPolicies policies = new TestPolicies(TestRoots.TESTNET);
    byte[] content = policies.bytes(1, 0, TestPolicies.baselineRules(), TestPolicies.SIG_SETS);
    byte[] baseline =
        PolicyEnvelope.encode(
            TestPolicies.SUITES,
            content,
            Protocol24Suites.registry()
                .rootProfile(TestRoots.TESTNET.profileId())
                .orElseThrow()
                .sign(TestRoots.TESTNET.privateKeys(), RootPurpose.POLICY, content));
    File root =
        PolicyTestSupport.write(
            temp.resolve("root.json").toFile(), rootJson(TestRoots.TESTNET, 1, baseline));

    System.setProperty("redpanda.testRoot", root.getPath());
    try (IsolatedNodeClasses node =
            IsolatedNodeClasses.withProvider(PolicyStartup.class, BcAlgorithmProvider.class, temp)
                .seeing(PolicyStartupWiringTest.class);
        LogCapture log = new LogCapture(PolicyStartup.class)) {
      Object started =
          node.invokeStatic(PolicyStartupWiringTest.class, "startWithTheSwitchOn", new Class<?>[0]);

      assertThat(started).isEqualTo(true);
      assertThat(log.at(Level.WARN))
          .singleElement()
          .asString()
          .contains("TEST ROOT", root.getPath());
      assertThat(log.at(Level.INFO))
          .containsExactly(
              "crypto policy file: "
                  + new File(Settings.SAVE_DIR, "cryptoPolicy" + PORT + ".json"));
    } finally {
      System.clearProperty("redpanda.testRoot");
    }
  }
}
