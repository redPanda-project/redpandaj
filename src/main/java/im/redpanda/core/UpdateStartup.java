package im.redpanda.core;

import im.redpanda.crypto.policy.EmbeddedRoot;
import im.redpanda.crypto.policy.TrustedRoot;
import im.redpanda.crypto.policy.UpdateVerifier;
import im.redpanda.crypto.suite.Protocol24Suites;
import java.util.Optional;
import lombok.extern.slf4j.Slf4j;

/**
 * Gives the node the verifier of update format v2 in a build with an embedded root; with the switch
 * off it does nothing at all. Runs before any thread of the node starts, whatever protocol the node
 * speaks.
 */
@Slf4j
public final class UpdateStartup {

  private UpdateStartup() {}

  /**
   * @throws IllegalStateException if the switch is on and the embedded root is missing or unusable
   */
  public static void start(ServerContext serverContext) {
    // a local, not the constant itself, so that the calls below are in the class file of any build
    boolean active = EmbeddedRoot.ACTIVE;
    if (!active) {
      return;
    }
    start(
        serverContext,
        EmbeddedRoot.forUpdates(PolicyRootFile.embedded(Protocol24Suites.registry())));
  }

  /** For tests, which bring their own root; no production class calls this. */
  public static void start(ServerContext serverContext, Optional<TrustedRoot> root) {
    root.ifPresent(
        trusted -> {
          serverContext.setUpdateVerifier(UpdateVerifier.of(Protocol24Suites.registry(), trusted));
          log.info(
              "updates are taken in format v2 only, signed under root profile {}",
              serverContext.getUpdateVerifier().rootProfile());
        });
  }
}
