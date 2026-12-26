package im.redpanda.transport;

import im.redpanda.ops.Log;
import java.util.HashMap;
import java.util.Map;
import java.util.function.BiConsumer;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * Reports the failures of a maintenance loop that must go on after an error. Failures are counted
 * per kind (exception class plus top stack frame), so one permanent failure does not hide another.
 * The first three failures of a kind are reported, then every hundredth; the others go to the debug
 * log. A kind that did not occur in a round starts again. Used by one thread only.
 */
final class RepeatedFailureReport {

  private static final Logger logger = LogManager.getLogger();

  /** Upper bound of the kinds that are tracked; further kinds share one entry. */
  static final int MAX_KINDS = 32;

  private static final String OTHER = "other";

  private final BiConsumer<String, Throwable> reporter;
  private final Map<String, Integer> counts = new HashMap<>();
  private final Map<String, Integer> countsOfThisRound = new HashMap<>();

  RepeatedFailureReport() {
    this(RepeatedFailureReport::reportToLogAndSentry);
  }

  RepeatedFailureReport(BiConsumer<String, Throwable> reporter) {
    this.reporter = reporter;
  }

  void failed(String what, Throwable failure) {
    String kind = kindOf(failure);
    if (!counts.containsKey(kind) && counts.size() >= MAX_KINDS) {
      kind = OTHER;
    }
    int count = counts.merge(kind, 1, Integer::sum);
    countsOfThisRound.put(kind, count);
    if (count <= 3 || count % 100 == 0) {
      try {
        reporter.accept(what, failure);
      } catch (Throwable reportingFailure) {
        logger.debug("could not report a failure", reportingFailure);
      }
    } else {
      logger.debug("{} failed again, not reported", what, failure);
    }
  }

  /** Call after every round: kinds that did not occur in it are forgotten. */
  void endRound() {
    counts.keySet().retainAll(countsOfThisRound.keySet());
    countsOfThisRound.clear();
  }

  private static String kindOf(Throwable failure) {
    StackTraceElement[] trace = failure.getStackTrace();
    return failure.getClass().getName() + (trace.length > 0 ? "@" + trace[0] : "");
  }

  private static void reportToLogAndSentry(String what, Throwable failure) {
    logger.warn("{} failed, going on", what, failure);
    // Log.sentry throws before Log.init has run; failed() catches that
    Log.sentry(failure);
  }
}
