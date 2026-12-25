package im.redpanda.transport;

import im.redpanda.ops.Log;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * Reports the failures of a maintenance loop that must go on after an error. The first three
 * failures of a streak are reported, then every hundredth, so a permanent failure stays visible
 * without flooding the log or Sentry. A round without any failure ends the streak. Used by one
 * thread only.
 */
final class RepeatedFailureReport {

  private static final Logger logger = LogManager.getLogger();

  private int consecutive;
  private boolean failedThisRound;

  void failed(String what, Throwable failure) {
    consecutive++;
    failedThisRound = true;
    if (consecutive > 3 && consecutive % 100 != 0) {
      return;
    }
    try {
      logger.warn("{} failed, going on", what, failure);
      Log.sentry(failure);
    } catch (Throwable reportingFailure) {
      // Log.sentry throws before Log.init has run; the loop must not die of that
      logger.debug("could not report a failure", reportingFailure);
    }
  }

  /** Call after every round. */
  void endRound() {
    if (!failedThisRound) {
      consecutive = 0;
    }
    failedThisRound = false;
  }

  int consecutiveFailures() {
    return consecutive;
  }
}
