package im.redpanda.core;

import static im.redpanda.core.PolicyTestSupport.rootFile;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import im.redpanda.core.PolicyTestSupport.LogCapture;
import im.redpanda.crypto.policy.EmbeddedRoot;
import im.redpanda.crypto.policy.PolicyDecision;
import im.redpanda.crypto.policy.RootProfile;
import im.redpanda.crypto.policy.TestPolicies;
import im.redpanda.crypto.policy.TestRoots;
import im.redpanda.crypto.policy.TrustedRoot;
import java.io.File;
import java.nio.file.Files;
import java.util.Optional;
import java.util.function.BinaryOperator;
import org.apache.logging.log4j.Level;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The start of the node's policy for every switch position. SLH-DSA is faked. */
class PolicyStartupTest {

  private static final int PORT = 4712;

  private final TestPolicies policies = new TestPolicies(TestRoots.TESTNET);

  @TempDir File directory;
  @TempDir File rootDirectory;

  private static ServerContext context(boolean protocol24) {
    ServerContext context = new ServerContext();
    context.setPort(PORT);
    context.setProtocol24(protocol24);
    return context;
  }

  private ServerContext start(String testRoot) {
    return start(testRoot, false, EmbeddedRoot::choose);
  }

  private ServerContext start(
      String testRoot, boolean embedded, BinaryOperator<Optional<TrustedRoot>> choose) {
    ServerContext context = context(true);
    PolicyStartup.start(
        context, directory, () -> policies.counting.registry, () -> testRoot, embedded, choose);
    return context;
  }

  private String testRoot(TestPolicies signer, long baselineEpoch) throws Exception {
    File file = new File(rootDirectory, "root" + signer.root.profileId() + ".json");
    return rootFile(file, signer, baselineEpoch).getPath();
  }

  @Test
  void withTheSwitchOffNothingIsReadOrCreated() {
    ServerContext context = context(false);

    PolicyStartup.start(
        context,
        directory,
        () -> {
          throw new AssertionError("registry");
        },
        () -> {
          throw new AssertionError("test root setting");
        },
        false,
        (embedded, injected) -> {
          throw new AssertionError("choose");
        });

    assertThat(context.getNodePolicy()).isNull();
    assertThat(directory.list()).isEmpty();
  }

  @Test
  void withoutARootThereIsAWarningAndNoService() {
    try (LogCapture log = new LogCapture(PolicyStartup.class)) {
      assertThat(start(null).getNodePolicy()).isNull();
      assertThat(log.at(Level.WARN)).singleElement().asString().contains("no root");
    }
    assertThat(directory.list()).isEmpty();
  }

  @Test
  void aTestRootIsNamedAsSuchAndNothingIsWritten() throws Exception {
    String path = testRoot(policies, 1);
    try (LogCapture log = new LogCapture(PolicyStartup.class)) {
      ServerContext context = start(path);

      assertThat(context.getNodePolicy().view().epoch()).isEqualTo(1);
      assertThat(context.getNodePolicy().view().testnetRoot()).isTrue();
      assertThat(log.at(Level.WARN))
          .singleElement()
          .asString()
          .contains("TEST ROOT", "profile 32769");
    }
    assertThat(directory.list()).isEmpty();
  }

  @Test
  void aBrokenTestRootStopsTheStart() throws Exception {
    String missing = new File(rootDirectory, "missing").getPath();
    assertThatThrownBy(() -> start(missing))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("test root file " + missing);

    File garbage = new File(rootDirectory, "garbage");
    Files.writeString(garbage.toPath(), "not json");
    assertThatThrownBy(() -> start(garbage.getPath()))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("not valid JSON");

    // a readable file whose baseline is signed by another root
    File foreign = new File(rootDirectory, "foreign");
    PolicyTestSupport.write(
        foreign,
        PolicyTestSupport.rootJson(
            TestRoots.TESTNET, 1, new TestPolicies(TestRoots.PRODUCTION).signed(1)));
    assertThatThrownBy(() -> start(foreign.getPath()))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining(foreign.getPath())
        .hasMessageContaining("WRONG_ROOT");
    assertThat(directory.list()).isEmpty();
  }

  @Test
  void aBuildWithItsOwnRootIgnoresTheTestRootAndDoesNotReadIt() throws Exception {
    TestPolicies production = new TestPolicies(TestRoots.PRODUCTION);
    TrustedRoot embedded =
        new TrustedRoot(
            RootProfile.of(policies.counting.registry, 1, production.root.encodedPublicKeys()),
            1,
            production.signed(1));
    // does not exist: reading it would fail the start
    String ignored = new File(rootDirectory, "missing").getPath();
    try (LogCapture log = new LogCapture(PolicyStartup.class)) {
      // this build embeds no resource, so the chooser stands in for it
      ServerContext context =
          start(
              ignored,
              true,
              (fromResource, injected) -> {
                assertThat(fromResource).isEmpty();
                assertThat(injected).isEmpty();
                return Optional.of(embedded);
              });

      assertThat(context.getNodePolicy().view().testnetRoot()).isFalse();
      assertThat(log.at(Level.WARN)).singleElement().asString().contains("ignoring the test root");
      assertThat(log.lines).noneMatch(line -> line.message().contains("TEST ROOT"));
    }
  }

  @Test
  void anAppliedPolicyHoldsAfterARestart() throws Exception {
    String path = testRoot(policies, 1);
    assertThat(start(path).getNodePolicy().accept(policies.signed(4)))
        .isEqualTo(PolicyDecision.APPLIED);

    ServerContext restarted = start(path);

    assertThat(restarted.getNodePolicy().view().epoch()).isEqualTo(4);
    assertThat(directory.list()).containsExactly("cryptoPolicy" + PORT + ".json");
  }

  @Test
  void aRestartWithAnotherRootIgnoresTheStoredPolicyAndLeavesTheFile() throws Exception {
    start(testRoot(policies, 1)).getNodePolicy().accept(policies.signed(4));
    File file = new PolicyFile(directory, PORT).file();
    byte[] stored = Files.readAllBytes(file.toPath());

    String other = testRoot(new TestPolicies(TestRoots.PRODUCTION), 2);
    ServerContext restarted = start(other);

    assertThat(restarted.getNodePolicy().view().epoch()).isEqualTo(2);
    assertThat(Files.readAllBytes(file.toPath())).isEqualTo(stored);
    assertThat(start(testRoot(policies, 1)).getNodePolicy().view().epoch()).isEqualTo(4);
  }
}
