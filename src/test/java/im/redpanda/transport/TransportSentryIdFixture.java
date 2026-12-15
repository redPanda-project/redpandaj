package im.redpanda.transport;

import io.sentry.Breadcrumb;
import io.sentry.IScope;
import io.sentry.Sentry;
import io.sentry.SentryLevel;
import java.nio.charset.StandardCharsets;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest} (review 08-1): a {@code transport}
 * class that takes key bytes from the {@code SentryId} the listed classes of io.sentry return — a
 * return type is no dependency to ArchUnit, so only a member allow-list sees these. Plus members
 * production uses, which must pass. Test source only, so it never reaches the production class set
 * the real rules check.
 */
public final class TransportSentryIdFixture {

  private TransportSentryIdFixture() {}

  /** 128 bits of a {@code java.util.Random} as a key, through {@code Object}. */
  public static byte[] keyFromLastEventId() {
    Object id = Sentry.getLastEventId();
    return id.toString().getBytes(StandardCharsets.US_ASCII);
  }

  public static byte[] keyFromScope(IScope scope) {
    Object id = scope.getLastEventId();
    return id.toString().getBytes(StandardCharsets.US_ASCII);
  }

  /** An overload of a pinned member's name that production does not call. */
  public static void unusedCaptureOverload() {
    Sentry.captureMessage("x", SentryLevel.WARNING);
  }

  /**
   * Passes: {@code captureMessage(String)} is pinned, and its {@code SentryId} return value cannot
   * be policed (the "cannot see" block of the test).
   */
  public static byte[] allowedCaptureReturnValue() {
    Object id = Sentry.captureMessage("x");
    return id.toString().getBytes(StandardCharsets.US_ASCII);
  }

  /** Passes: what transport does with Sentry today. */
  public static void allowedBreadcrumb() {
    Breadcrumb breadcrumb = new Breadcrumb();
    breadcrumb.setCategory("IO");
    breadcrumb.setLevel(SentryLevel.WARNING);
    Sentry.addBreadcrumb(breadcrumb);
  }
}
