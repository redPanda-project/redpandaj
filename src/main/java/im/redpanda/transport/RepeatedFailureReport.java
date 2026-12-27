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
 * log. A kind that did not occur for {@link #FORGET_AFTER_ROUNDS} rounds starts again. Used by one
 * thread only.
 */
final class RepeatedFailureReport {

  private static final Logger logger = LogManager.getLogger();

  /** Upper bound of the kinds that are tracked; further kinds share one entry. */
  static final int MAX_KINDS = 32;

  /**
   * A kind is forgotten after this many rounds in a row without it. It must outlast the gaps of a
   * failure that does not occur in every round: a failed dial leaves its peer "connecting" for 10
   * to 15 s, in which it is not dialled again, and the rounds of both loops take 1 s or a little
   * more at the least. 120 rounds are therefore two minutes or more, several such cycles.
   */
  static final int FORGET_AFTER_ROUNDS = 120;

  private static final String OTHER = "other";

  private final BiConsumer<String, Throwable> reporter;
  private final Map<String, Integer> counts = new HashMap<>();
  private final Map<String, Integer> lastRounds = new HashMap<>();
  private int round;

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
    lastRounds.put(kind, round);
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

  /** Call after every round: kinds that have not occurred for long enough are forgotten. */
  void endRound() {
    round++;
    lastRounds.values().removeIf(last -> round - last > FORGET_AFTER_ROUNDS);
    counts.keySet().retainAll(lastRounds.keySet());
  }

  private static String kindOf(Throwable failure) {
    StackTraceElement[] trace = failure.getStackTrace();
    return failure.getClass().getName() + (trace.length > 0 ? "@" + trace[0] : "");
  }

  private static void reportToLogAndSentry(String what, Throwable failure) {
    logger.warn("{} failed, going on", what, failure);
    // with Sentry allowed, Log.sentry throws until Log.init has run; failed() catches that
    Log.sentry(failure);
  }
}
