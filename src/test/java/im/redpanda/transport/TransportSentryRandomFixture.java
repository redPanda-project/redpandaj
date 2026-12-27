package im.redpanda.transport;

import io.sentry.Breadcrumb;
import io.sentry.Sentry;
import io.sentry.SentryLevel;
import io.sentry.SentryUUID;
import io.sentry.SpanId;
import java.nio.charset.StandardCharsets;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest}: a {@code transport} class that
 * takes key bytes from io.sentry's identifiers, which come from a non-cryptographic {@code Random}
 * ({@code io.sentry.util.UUIDGenerator}) without naming {@code java.util.Random}. Plus the
 * io.sentry classes production uses, which must pass. Test source only, so it never reaches the
 * production class set the real rules check.
 */
public final class TransportSentryRandomFixture {

  private TransportSentryRandomFixture() {}

  /** 32 hex digits of a 128-bit Sentry id as a private key. */
  public static byte[] keyFromSentryId() {
    return SentryUUID.generateSentryId().getBytes(StandardCharsets.US_ASCII);
  }

  public static byte[] keyFromSpanId() {
    return SentryUUID.generateSpanId().getBytes(StandardCharsets.US_ASCII);
  }

  public static byte[] keyFromSpanIdObject() {
    return new SpanId().toString().getBytes(StandardCharsets.US_ASCII);
  }

  /** Allowed: what transport does with Sentry today. */
  public static void allowedSentry() {
    Breadcrumb breadcrumb = new Breadcrumb();
    breadcrumb.setLevel(SentryLevel.WARNING);
    Sentry.addBreadcrumb(breadcrumb);
  }
}
