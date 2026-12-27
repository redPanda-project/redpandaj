package im.redpanda.core;

import static im.redpanda.core.PolicyTestSupport.rootFile;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.gson.JsonObject;
import im.redpanda.core.PolicyTestSupport.LogCapture;
import im.redpanda.crypto.policy.EmbeddedRoot;
import im.redpanda.crypto.policy.MemoryPolicyStore;
import im.redpanda.crypto.policy.PolicyDecision;
import im.redpanda.crypto.policy.PolicyService;
import im.redpanda.crypto.policy.PolicyStore;
import im.redpanda.crypto.policy.RootProfile;
import im.redpanda.crypto.policy.TestPolicies;
import im.redpanda.crypto.policy.TestRoots;
import im.redpanda.crypto.policy.TrustedRoot;
import im.redpanda.crypto.suite.Protocol24Suites;
import im.redpanda.crypto.suite.SuiteRegistry;
import java.io.File;
import java.nio.file.Files;
import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;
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

  /** The choice of a build with the root switch in the given position. */
  private static PolicyStartup.RootChoice switched(boolean active) {
    return (embedded, injected) -> TestPolicies.chooseRoot(active, embedded, injected);
  }

  /** A build without a root of its own, whatever the switch of this one is. */
  private ServerContext start(String testRoot) {
    return start(testRoot, switched(false));
  }

  private ServerContext start(String testRoot, PolicyStartup.RootChoice choose) {
    ServerContext context = context(true);
    PolicyStartup.start(
        context, directory, () -> policies.counting.registry, () -> testRoot, choose);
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
              (fromResource, injected) -> {
                assertThat(fromResource.get().isPresent())
                    .isEqualTo(
                        PolicyRootFile.class.getResource(PolicyRootFile.EMBEDDED_RESOURCE) != null);
                return switched(true).apply(() -> Optional.of(embedded), injected);
              });

      assertThat(context.getNodePolicy().view().testnetRoot()).isFalse();
      assertThat(log.at(Level.WARN)).singleElement().asString().contains("ignoring the test root");
      assertThat(log.lines).noneMatch(line -> line.message().contains("TEST ROOT"));
    }
  }

  @Test
  void theStartChoosesAsTheBuildSwitchSaysAndReadsOnlyThatRoot() {
    Supplier<Optional<TrustedRoot>> chosen = () -> Optional.of(policies.trusted(1, new byte[] {1}));
    Supplier<Optional<TrustedRoot>> other =
        () -> {
          throw new AssertionError("this root is not to be read");
        };

    assertThat(
            EmbeddedRoot.ACTIVE
                ? PolicyStartup.chooseByTheSwitch(chosen, other)
                : PolicyStartup.chooseByTheSwitch(other, chosen))
        .isPresent();
  }

  @Test
  void anAppliedPolicyHoldsAfterARestart() throws Exception {
    String path = testRoot(policies, 1);
    assertThat(start(path).getNodePolicy().accept(policies.signed(4)).decision())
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

  @Test
  void anOlderPolicyDoesNotReplaceTheOneInAFileOfAnotherVersion() throws Exception {
    String path = testRoot(policies, 1);
    start(path).getNodePolicy().accept(policies.signed(9));
    File file = new PolicyFile(directory, PORT).file();
    Files.writeString(
        file.toPath(), Files.readString(file.toPath()).replace("\"version\":1", "\"version\":2"));

    ServerContext restarted = start(path);

    assertThat(restarted.getNodePolicy().view().epoch()).isEqualTo(9);
    assertThat(restarted.getNodePolicy().accept(policies.signed(4)).decision())
        .isEqualTo(PolicyDecision.LOWER_EPOCH);
  }

  @Test
  void aTestRootFileThatIsTooLargeOrHasAFractionStopsTheStart() throws Exception {
    File large = new File(rootDirectory, "large");
    Files.write(large.toPath(), new byte[2 * PolicyStore.MAX_STORED_BYTES + 1]);
    assertThatThrownBy(() -> start(large.getPath()))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("too large");

    for (String member : List.of("rootProfile", "minPolicyEpoch")) {
      JsonObject json = PolicyTestSupport.rootJson(TestRoots.TESTNET, 1, policies.signed(1));
      json.addProperty(member, json.get(member).getAsInt() + 0.5);
      File fraction = PolicyTestSupport.write(new File(rootDirectory, member), json);
      assertThatThrownBy(() -> start(fraction.getPath()))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("not a whole number");
    }
  }

  @Test
  void theNodeWaitsAfterAFailedWriteOfItsPolicy() throws Exception {
    NodePolicy policy = start(testRoot(policies, 1)).getNodePolicy();
    // a directory with a file in it in the place of the temporary file: writing fails
    File tmp = new File(directory, "cryptoPolicy" + PORT + ".json.tmp");
    assertThat(tmp.mkdir()).isTrue();
    File inside = new File(tmp, "x");
    Files.writeString(inside.toPath(), "x");
    assertThat(policy.accept(policies.signed(2)).decision()).isEqualTo(PolicyDecision.NOT_STORED);
    assertThat(inside.delete()).isTrue();
    assertThat(tmp.delete()).isTrue();

    // the disk would take it now, but the node does not ask it again at once
    assertThat(policy.accept(policies.signed(2)).decision()).isEqualTo(PolicyDecision.NOT_STORED);
    assertThat(directory.list()).isEmpty();
  }

  /** A build whose switch is on has to embed a root that is usable; one without it needs none. */
  private static void requireUsableRoot(
      SuiteRegistry registry, boolean active, Supplier<Optional<TrustedRoot>> embedded) {
    if (!active) {
      return;
    }
    TrustedRoot root =
        embedded.get().orElseThrow(() -> new IllegalStateException("no root is embedded"));
    new PolicyService(registry, root, new MemoryPolicyStore());
  }

  @Test
  void theRootThisBuildEmbedsIsUsableIfItsSwitchIsOn() {
    SuiteRegistry registry = Protocol24Suites.registry();
    requireUsableRoot(registry, EmbeddedRoot.ACTIVE, () -> PolicyRootFile.embedded(registry));
  }

  @Test
  void theCheckOfTheEmbeddedRootCatchesAMissingOneAndABadBaseline() {
    SuiteRegistry registry = policies.counting.registry;
    requireUsableRoot(registry, false, Optional::empty);
    requireUsableRoot(registry, true, () -> Optional.of(policies.trusted(1, policies.signed(1))));
    assertThatThrownBy(() -> requireUsableRoot(registry, true, Optional::empty))
        .isInstanceOf(IllegalStateException.class);
    byte[] foreign = new TestPolicies(TestRoots.PRODUCTION).signed(1);
    assertThatThrownBy(
            () ->
                requireUsableRoot(registry, true, () -> Optional.of(policies.trusted(1, foreign))))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("WRONG_ROOT");
  }
}
