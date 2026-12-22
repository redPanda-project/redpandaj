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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * A build from main behaves as before with the protocol 24 switch on and no test root: no policy,
 * no file, and updates are verified against the same key as ever.
 */
class MainBuildBehavesAsBeforeTest {

  private static final int PORT = 4713;

  @TempDir File directory;

  private static ServerContext context() {
    ServerContext context = new ServerContext();
    context.setPort(PORT);
    context.setProtocol24(true);
    return context;
  }

  @Test
  void thisBuildEmbedsNoRoot() {
    assertThat(EmbeddedRoot.ACTIVE).isFalse();
    assertThat(PolicyRootFile.class.getResource(PolicyRootFile.EMBEDDED_RESOURCE)).isNull();
  }

  @Test
  void theSwitchAloneCreatesNeitherServiceNorFile() {
    assumeThat(Settings.TEST_ROOT).isNull();
    ServerContext context = context();

    // the start of the node as App runs it
    PolicyStartup.start(context);

    assertThat(context.getNodePolicy()).isNull();
    assertThat(new PolicyFile(new File(Settings.SAVE_DIR), PORT).file()).doesNotExist();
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
        // the operator's command line tool; the node never runs it
        .filteredOn(
            type -> !type.getName().startsWith(Updater.class.getPackageName() + ".PolicyTool"))
        .allSatisfy(
            type ->
                assertThat(type.getDirectDependenciesFromSelf())
                    .extracting(dependency -> dependency.getTargetClass().getName())
                    .noneMatch(
                        name ->
                            name.startsWith("im.redpanda.crypto.policy.")
                                || name.startsWith("im.redpanda.core.Policy")
                                || name.equals(NodePolicy.class.getName())));
  }
}
