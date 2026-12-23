package im.redpanda.core;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.crypto.policy.EmbeddedRoot;
import im.redpanda.crypto.policy.TestRoots;
import im.redpanda.crypto.policy.TrustedRoot;
import im.redpanda.crypto.suite.Protocol24Suites;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class UpdateStartupTest {

  /** A verifier only in a build with an embedded root, whatever protocol the node speaks. */
  @Test
  void theStartFollowsTheRootSwitchNotTheProtocolSwitch() {
    for (boolean protocol24 : new boolean[] {false, true}) {
      ServerContext context = new ServerContext();
      context.setProtocol24(protocol24);

      UpdateStartup.start(context);

      if (EmbeddedRoot.ACTIVE) {
        TrustedRoot embedded = PolicyRootFile.embedded(Protocol24Suites.registry()).orElseThrow();
        assertThat(context.getUpdateVerifier().rootProfile()).isEqualTo(embedded.profile().id());
      } else {
        assertThat(context.getUpdateVerifier()).isNull();
      }
    }
  }

  @Test
  void theVerifierIsThatOfTheRoot() {
    ServerContext context = new ServerContext();

    UpdateStartup.start(context, Optional.empty());
    assertThat(context.getUpdateVerifier()).isNull();

    UpdateStartup.start(
        context, Optional.of(new TrustedRoot(TestRoots.TESTNET.profile(), 1, new byte[1])));
    assertThat(context.getUpdateVerifier().rootProfile()).isEqualTo(TestRoots.TESTNET.profileId());
  }
}
