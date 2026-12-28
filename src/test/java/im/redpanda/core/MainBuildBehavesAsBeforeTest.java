package im.redpanda.core;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assumptions.assumeThat;

import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.core.importer.ImportOption;
import im.redpanda.crypto.policy.EmbeddedRoot;
import im.redpanda.identity.NodeId;
import im.redpanda.identity.crypt.Base58;
import im.redpanda.ops.Settings;
import im.redpanda.updater.Updater;
import java.io.File;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * A build from main behaves as before with the protocol 24 switch on and no test root: no policy,
 * no verifier of update format v2, no file, and updates are verified against the same key as ever.
 * A build whose root switch is on starts the policy and the verifier under its embedded root
 * instead.
 */
class MainBuildBehavesAsBeforeTest {

  private static final int PORT = 4713;

  private static final List<String> OPERATOR_ONLY =
      List.of(
          "im.redpanda.updater.PolicyTool",
          "im.redpanda.updater.PolicyLoad",
          "im.redpanda.updater.UpdateTool",
          "im.redpanda.updater.OperatorInput",
          "im.redpanda.crypto.policy.PolicySigning",
          "im.redpanda.crypto.policy.UpdateSigning",
          "im.redpanda.crypto.policy.PolicyDraft");

  /** What the updater may know of the policy package: the signed update and its verifier. */
  private static final List<String> UPDATE_SIGNATURE =
      List.of(
          "im.redpanda.crypto.policy.UpdateStatement", "im.redpanda.crypto.policy.UpdateVerifier");

  @TempDir File directory;

  private static ServerContext context() {
    ServerContext context = new ServerContext();
    context.setPort(PORT);
    context.setProtocol24(true);
    return context;
  }

  @Test
  void theProtocolSwitchAloneCreatesServicesOnlyWithAnEmbeddedRootAndNeverAFile() {
    assumeThat(Settings.TEST_ROOT).isNull();
    ServerContext context = context();

    PolicyStartup.start(context);
    UpdateStartup.start(context);

    if (EmbeddedRoot.ACTIVE) {
      assertThat(context.getNodePolicy()).isNotNull();
      assertThat(context.getUpdateVerifier()).isNotNull();
    } else {
      assertThat(context.getNodePolicy()).isNull();
      assertThat(context.getUpdateVerifier()).isNull();
    }
    assertThat(new PolicyFile(new File(Settings.SAVE_DIR), PORT).file()).doesNotExist();
  }

  @Test
  void theNodeNeverRunsTheOperatorTool() {
    assertThat(
            new ClassFileImporter()
                .withImportOption(ImportOption.Predefined.DO_NOT_INCLUDE_TESTS)
                .importPackages("im.redpanda"))
        .filteredOn(type -> !OPERATOR_ONLY.contains(topLevel(type.getName())))
        .isNotEmpty()
        .allSatisfy(
            type ->
                assertThat(type.getDirectDependenciesFromSelf())
                    .extracting(dependency -> topLevel(dependency.getTargetClass().getName()))
                    .doesNotContainAnyElementsOf(OPERATOR_ONLY));
  }

  private static String topLevel(String className) {
    int inner = className.indexOf('$');
    return inner < 0 ? className : className.substring(0, inner);
  }

  @Test
  void theUpdaterVerifiesAgainstItsKeyAsBeforeAndKnowsNothingOfTheRoot() throws Exception {
    NodeId expected =
        NodeId.importPublic(Base58.decode(Updater.PUBLIC_SIGNING_KEY_OF_CORE_DEVELOPERS));
    assertThat(Updater.getPublicUpdaterKey().exportPublic()).isEqualTo(expected.exportPublic());
    assertThat(
            new ClassFileImporter()
                // without the test classes, among them a fixture that offends on purpose
                .withImportOption(ImportOption.Predefined.DO_NOT_INCLUDE_TESTS)
                .importPackagesOf(Updater.class))
        .isNotEmpty()
        // the operator's command line tool; see theNodeNeverRunsTheOperatorTool
        .filteredOn(type -> !OPERATOR_ONLY.contains(topLevel(type.getName())))
        .allSatisfy(
            type ->
                assertThat(type.getDirectDependenciesFromSelf())
                    .extracting(dependency -> dependency.getTargetClass().getName())
                    .filteredOn(name -> !UPDATE_SIGNATURE.contains(topLevel(name)))
                    .noneMatch(
                        name ->
                            name.startsWith("im.redpanda.crypto.policy.")
                                || name.startsWith("im.redpanda.core.Policy")
                                || name.equals(NodePolicy.class.getName())));
  }
}
