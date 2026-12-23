package im.redpanda.core;

import im.redpanda.crypto.identity.OwnIdentity;
import im.redpanda.crypto.identity.UnixClock;
import im.redpanda.ops.Job;
import im.redpanda.ops.Settings;
import java.io.File;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.security.GeneralSecurityException;
import java.util.Optional;
import java.util.function.Consumer;
import lombok.extern.slf4j.Slf4j;

/**
 * Wires the node's own identity anchor and key bundle into the start of the node, behind the
 * protocol 24 switch. With the switch off it does nothing at all. Nothing is sent yet.
 */
@Slf4j
public final class OwnIdentityStartup {

  private static final long REFRESH_INTERVAL_MILLIS = 60L * 1000L;

  /** How many ticks apart the attempts are while refreshing keeps failing: one hour. */
  private static final int TICKS_BETWEEN_RETRIES = 60;

  /** How many bundles can be signed on consecutive ticks. */
  private static final int SIGNATURE_BURST = 4;

  /** After how many ticks one more bundle may be signed: one hour. */
  private static final int TICKS_PER_SIGNATURE = 60;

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
    executor.accept(refreshJob(serverContext, identity::refresh));
  }

  /** {@link OwnIdentity#refresh()}; replaced in the tests of the job's pacing. */
  interface Refresh {
    Optional<String> run() throws GeneralSecurityException;
  }

  static Job refreshJob(ServerContext serverContext, Refresh refresh) {
    return new RefreshJob(serverContext, refresh);
  }

  /**
   * Signs off the selector thread. Looks at once and then every minute whether a bundle is due, so
   * that a corrected clock is followed soon; such a look costs next to nothing. A failed run is
   * retried by the next one and, if that fails too, hourly. A clock that keeps jumping would make a
   * bundle due on every tick, so after {@value #SIGNATURE_BURST} signatures only one more is made
   * per hour. Both are counted in ticks, not with that clock.
   */
  private static final class RefreshJob extends Job {

    private final Refresh refresh;
    private int failuresInARow;
    private int ticksToSkip;
    private int signaturesLeft = SIGNATURE_BURST;
    private int ticksTowardsNextSignature;

    private RefreshJob(ServerContext serverContext, Refresh refresh) {
      super(serverContext, REFRESH_INTERVAL_MILLIS, true);
      this.refresh = refresh;
    }

    @Override
    public void init() {
      // nothing to set up
    }

    @Override
    public void work() {
      earnSignature();
      if (ticksToSkip > 0) {
        ticksToSkip--;
        return;
      }
      if (signaturesLeft == 0) {
        return;
      }
      try {
        Optional<String> signed = refresh.run();
        failuresInARow = 0;
        signed.ifPresent(
            bundle -> {
              signaturesLeft--;
              log.info("new key bundle: {}", bundle);
            });
      } catch (GeneralSecurityException e) {
        backOff();
        log.error("could not refresh the identity key bundle: {}", e.getMessage(), e);
      } catch (RuntimeException e) {
        backOff();
        // reported by Job
        throw e;
      }
    }

    private void earnSignature() {
      if (signaturesLeft == SIGNATURE_BURST) {
        ticksTowardsNextSignature = 0;
      } else if (++ticksTowardsNextSignature == TICKS_PER_SIGNATURE) {
        ticksTowardsNextSignature = 0;
        signaturesLeft++;
      }
    }

    private void backOff() {
      failuresInARow++;
      ticksToSkip = failuresInARow == 1 ? 0 : TICKS_BETWEEN_RETRIES - 1;
    }
  }
}
