package im.redpanda.updater;

import im.redpanda.identity.NodeId;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;

/**
 * Test-only bridge to the updater's package-private test hooks, for tests outside this package (the
 * golden tests of T189; same idea as {@code im.redpanda.transport.PeerTestSupport}).
 *
 * <p>It only uses hooks that already exist for {@code UpdateHardeningTest}: {@link
 * Updater#setPublicUpdaterKeyForTests} / {@link Updater#resetPublicUpdaterKeyForTests}, {@link
 * UpdateTransfer#updateTaskPool} with {@link UpdateTransfer#SAME_THREAD_TASK_POOL}, and {@link
 * UpdateTransfer#restartAction}. No reflection, no new production seam.
 */
public final class UpdaterTestSupport {

  private UpdaterTestSupport() {}

  /**
   * Until the returned session is closed, the update handlers verify against {@code updaterKey}
   * instead of the hard-coded key of the core developers, install on the calling thread, and the
   * restart a jar install triggers (two seconds later, on another thread) is recorded instead of
   * exiting the JVM.
   */
  public static Session trust(NodeId updaterKey) {
    return new Session(updaterKey);
  }

  /** See {@link #trust(NodeId)}. */
  public static final class Session implements AutoCloseable {

    private final Executor taskPoolBefore = UpdateTransfer.updateTaskPool;
    private final CountDownLatch restartTriggered = new CountDownLatch(1);

    private Session(NodeId updaterKey) {
      Updater.setPublicUpdaterKeyForTests(updaterKey);
      UpdateTransfer.updateTaskPool = UpdateTransfer.SAME_THREAD_TASK_POOL;
      UpdateTransfer.restartAction = restartTriggered::countDown;
    }

    /**
     * Waits for the restart trigger of an accepted jar update. A test that had a jar accepted must
     * wait for it, so that the delayed trigger cannot fire into a later test of the same JVM.
     */
    public boolean awaitRestartTrigger(long timeoutSeconds) throws InterruptedException {
      return restartTriggered.await(timeoutSeconds, TimeUnit.SECONDS);
    }

    @Override
    public void close() {
      Updater.resetPublicUpdaterKeyForTests();
      UpdateTransfer.updateTaskPool = taskPoolBefore;
      // deliberately a no-op and not the production System.exit(0), as in UpdateHardeningTest: a
      // straggling restart trigger must never be able to kill the Surefire fork
      UpdateTransfer.restartAction = () -> {};
    }
  }
}
