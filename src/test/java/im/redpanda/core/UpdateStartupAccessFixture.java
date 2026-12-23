package im.redpanda.core;

import im.redpanda.crypto.policy.EmbeddedRoot;
import im.redpanda.crypto.policy.TrustedRoot;
import im.redpanda.crypto.policy.UpdateVerifier;
import im.redpanda.crypto.suite.SuiteRegistry;
import im.redpanda.ops.Settings;
import java.io.File;
import java.io.IOException;
import java.util.Optional;

/** Offends on purpose: what only the start of the update verifier may do. Never run. */
public final class UpdateStartupAccessFixture {

  private UpdateStartupAccessFixture() {}

  static Optional<TrustedRoot> choose(Optional<TrustedRoot> root) {
    return EmbeddedRoot.forUpdates(root);
  }

  static TrustedRoot readAnother(SuiteRegistry registry) throws IOException {
    File file = new File(System.getProperty("root", String.valueOf(Settings.TEST_ROOT)));
    return PolicyRootFile.read(registry, file);
  }

  static UpdateVerifier build(SuiteRegistry registry, TrustedRoot root) {
    return UpdateVerifier.of(registry, root);
  }

  static void set(ServerContext context, UpdateVerifier verifier) {
    context.setUpdateVerifier(verifier);
  }

  static void startWithARootOfItsOwn(ServerContext context, Optional<TrustedRoot> root) {
    UpdateStartup.start(context, root);
  }

  static void startAgain(ServerContext context) {
    UpdateStartup.start(context);
  }

  static LocalSettings readSettings(int port) throws IOException {
    return LocalSettings.read(port);
  }

  static void writeSettings(int port, UpdateRecord record) throws IOException {
    LocalSettings.writeUpdateRecord(port, false, record);
  }
}
