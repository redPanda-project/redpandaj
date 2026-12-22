package im.redpanda.core;

import im.redpanda.crypto.policy.EmbeddedRoot;
import im.redpanda.crypto.policy.PolicyService;
import im.redpanda.crypto.policy.TrustedRoot;
import im.redpanda.crypto.suite.Protocol24Suites;
import im.redpanda.crypto.suite.SuiteRegistry;
import im.redpanda.ops.Settings;
import java.io.File;
import java.io.IOException;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;
import lombok.extern.slf4j.Slf4j;

/**
 * Sets up the node's crypto policy, behind the protocol 24 switch and only if there is a root to
 * trust. With the switch off it does nothing at all. It starts no thread, sends nothing and writes
 * no file; a later {@link NodePolicy#accept} does, and must not run on the selector thread.
 */
@Slf4j
public final class PolicyStartup {

  private PolicyStartup() {}

  /** Which of the two roots to trust. */
  interface RootChoice {
    Optional<TrustedRoot> apply(
        Supplier<Optional<TrustedRoot>> embedded, Supplier<Optional<TrustedRoot>> injected);
  }

  /**
   * @throws IllegalStateException if the root to trust or its baseline is unusable
   */
  public static void start(ServerContext serverContext) {
    start(
        serverContext,
        new File(Settings.SAVE_DIR),
        Protocol24Suites::registry,
        () -> Settings.TEST_ROOT,
        PolicyStartup::chooseByTheSwitch);
  }

  /**
   * @param testRootPath the path of a test root file, or null
   * @param choose {@link #chooseByTheSwitch}
   */
  static void start(
      ServerContext serverContext,
      File directory,
      Supplier<SuiteRegistry> suites,
      Supplier<String> testRootPath,
      RootChoice choose) {
    if (!serverContext.isProtocol24()) {
      return;
    }
    SuiteRegistry registry = suites.get();
    String path = testRootPath.get();
    AtomicBoolean testRootAsked = new AtomicBoolean();
    Optional<TrustedRoot> root =
        choose.apply(
            () -> PolicyRootFile.embedded(registry),
            () -> {
              testRootAsked.set(true);
              return Optional.ofNullable(path).map(p -> testRoot(registry, p));
            });
    boolean injected = path != null && testRootAsked.get();
    if (path != null && !injected) {
      log.warn("ignoring the test root {}: this build has its own root", path);
    }
    if (root.isEmpty()) {
      log.warn("no root to trust: running without a crypto policy");
      return;
    }
    if (injected) {
      log.warn(
          "TEST ROOT in use, profile {}, from {}: not for operation",
          root.get().profile().id(),
          path);
    }
    PolicyFile file = new PolicyFile(directory, serverContext.getPort());
    log.info("crypto policy file: {}", file.file());
    PolicyService service;
    try {
      service = new PolicyService(registry, root.get(), file);
    } catch (IllegalStateException e) {
      String origin = injected ? "test root file " + path : "embedded root";
      throw new IllegalStateException("cannot use the " + origin + ": " + e.getMessage(), e);
    }
    serverContext.setNodePolicy(new NodePolicy(service));
  }

  /** The one place that looks at {@link EmbeddedRoot#ACTIVE}: the other root is not even read. */
  static Optional<TrustedRoot> chooseByTheSwitch(
      Supplier<Optional<TrustedRoot>> embedded, Supplier<Optional<TrustedRoot>> injected) {
    return EmbeddedRoot.choose(
        EmbeddedRoot.ACTIVE ? embedded.get() : Optional.empty(),
        EmbeddedRoot.ACTIVE ? Optional.empty() : injected.get());
  }

  private static TrustedRoot testRoot(SuiteRegistry registry, String path) {
    try {
      return PolicyRootFile.read(registry, new File(path));
    } catch (IOException | RuntimeException e) {
      throw new IllegalStateException(
          "cannot use the test root file " + path + ": " + e.getMessage(), e);
    }
  }
}
