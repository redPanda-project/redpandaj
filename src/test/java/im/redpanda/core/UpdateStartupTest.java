package im.redpanda.core;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.crypto.policy.TestRoots;
import im.redpanda.crypto.policy.TrustedRoot;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class UpdateStartupTest {

  @Test
  void thisBuildGivesTheNodeNoVerifier() {
    ServerContext context = new ServerContext();

    UpdateStartup.start(context);

    assertThat(context.getUpdateVerifier()).isNull();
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
