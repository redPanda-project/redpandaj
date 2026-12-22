package im.redpanda.core;

import im.redpanda.crypto.identity.OwnIdentity;
import im.redpanda.crypto.identity.UnixClock;
import im.redpanda.ops.Job;
import im.redpanda.ops.Settings;
import java.io.File;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.security.GeneralSecurityException;
import java.util.function.Consumer;
import lombok.extern.slf4j.Slf4j;

/**
 * Wires the node's own identity anchor and key bundle into the start of the node, behind the
 * protocol 24 switch. With the switch off it does nothing at all. Nothing is sent yet.
 */
@Slf4j
public final class OwnIdentityStartup {

  private static final long REFRESH_INTERVAL_MILLIS = 60L * 60L * 1000L;

  private OwnIdentityStartup() {}

  public static void start(ServerContext serverContext) {
    start(
        serverContext,
        new File(Settings.SAVE_DIR),
        () -> System.currentTimeMillis() / 1000,
        Job::start);
  }

  /**
   * @param executor starts the refresh job; the job never runs on the caller's thread
   */
  static void start(
      ServerContext serverContext, File directory, UnixClock clock, Consumer<Job> executor) {
    if (!serverContext.isProtocol24()) {
      return;
    }
    IdentityAnchorFile file = new IdentityAnchorFile(directory, serverContext.getPort());
    OwnIdentity identity = OwnIdentity.forNode(clock, file);
    serverContext.setOwnIdentity(identity);
    log.info("protocol 24 switch on: maintaining the identity anchor in {}", file.file());
    if (Files.notExists(file.file().toPath(), LinkOption.NOFOLLOW_LINKS)) {
      log.warn("no identity anchor at {}: a new identity will be created", file.file());
    }
    executor.accept(new RefreshJob(serverContext, identity));
  }

  /**
   * Signs off the selector thread, at once and then hourly. A failed run is retried by the next.
   */
  private static final class RefreshJob extends Job {

    private final OwnIdentity identity;

    private RefreshJob(ServerContext serverContext, OwnIdentity identity) {
      super(serverContext, REFRESH_INTERVAL_MILLIS, true);
      this.identity = identity;
    }

    @Override
    public void init() {
      // nothing to set up
    }

    @Override
    public void work() {
      try {
        identity.refresh().ifPresent(bundle -> log.info("new key bundle: {}", bundle));
      } catch (GeneralSecurityException e) {
        log.error("could not refresh the identity key bundle: {}", e.getMessage(), e);
      }
    }
  }
}
