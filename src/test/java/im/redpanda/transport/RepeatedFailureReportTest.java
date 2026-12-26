package im.redpanda.transport;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class RepeatedFailureReportTest {

  private final List<String> reported = new ArrayList<>();
  private final RepeatedFailureReport report =
      new RepeatedFailureReport((what, failure) -> reported.add(what));

  private void fail(String what, Throwable failure) {
    report.failed(what, failure);
  }

  /** Two throw sites, so the two failures differ in their top stack frame. */
  private static RuntimeException first() {
    return new IllegalStateException("a");
  }

  private static RuntimeException second() {
    return new IllegalStateException("b");
  }

  @Test
  void aPermanentFailureIsReportedThreeTimesAndThenEveryHundredth() {
    for (int i = 1; i <= 250; i++) {
      fail("a" + i, first());
      report.endRound();
    }

    assertThat(reported).containsExactly("a1", "a2", "a3", "a100", "a200");
  }

  @Test
  void aDifferentFailureIsNotHiddenByAPermanentOne() {
    for (int i = 0; i < 20; i++) {
      fail("permanent", first());
      report.endRound();
    }
    reported.clear();

    fail("permanent", first());
    fail("other", second());

    assertThat(reported).containsExactly("other");
  }

  @Test
  void aKindThatStopsOccurringStartsAgain() {
    for (int i = 0; i < 5; i++) {
      fail("x", first());
      report.endRound();
    }
    roundsWithoutFailure(RepeatedFailureReport.FORGET_AFTER_ROUNDS);
    reported.clear();

    fail("x", first());

    assertThat(reported).containsExactly("x");
  }

  @Test
  void aKindIsStillKnownShortlyBeforeItIsForgotten() {
    for (int i = 0; i < 5; i++) {
      fail("x", first());
      report.endRound();
    }
    roundsWithoutFailure(RepeatedFailureReport.FORGET_AFTER_ROUNDS - 1);
    reported.clear();

    fail("x", first());

    assertThat(reported).isEmpty();
  }

  @Test
  void aFailureThatOccursOnlyEveryThirdRoundIsThrottled() {
    for (int i = 1; i <= 10; i++) {
      fail("x" + i, first());
      report.endRound();
      roundsWithoutFailure(2);
    }

    assertThat(reported).containsExactly("x1", "x2", "x3");
  }

  @Test
  void nothingEscapesWhenTheReporterThrows() {
    RepeatedFailureReport throwing =
        new RepeatedFailureReport(
            (what, failure) -> {
              throw new IllegalStateException("cannot report");
            });

    assertThatCode(() -> throwing.failed("x", first())).doesNotThrowAnyException();
  }

  private void roundsWithoutFailure(int rounds) {
    for (int i = 0; i < rounds; i++) {
      report.endRound();
    }
  }

  @Test
  void theNumberOfTrackedKindsIsBounded() {
    for (int i = 0; i < RepeatedFailureReport.MAX_KINDS + 10; i++) {
      // a class per kind is not needed: the message does not count, the class does, so use
      // distinct exception classes through a generated sub-name
      fail("k" + i, new KindException(i));
    }

    // every kind beyond the bound shares one entry, which is reported three times at most
    assertThat(reported).hasSizeLessThanOrEqualTo(RepeatedFailureReport.MAX_KINDS + 3);
  }

  /** The kind depends on the class name, so each number needs its own name: use the stack. */
  private static final class KindException extends RuntimeException {
    KindException(int i) {
      super("k" + i);
      setStackTrace(new StackTraceElement[] {new StackTraceElement("C", "m" + i, "C.java", i)});
    }
  }
}
