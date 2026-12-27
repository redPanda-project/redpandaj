package im.redpanda.crypto.policy;

import im.redpanda.crypto.SuiteId;
import java.util.Objects;

/**
 * One rule of a policy.
 *
 * @param suite may name a suite this build does not ship
 * @param state the state of the suite
 * @param sunsetHint a hint for logs and UI only, a {@code uint64} on the wire
 */
public record SuiteRule(SuiteId suite, SuiteState state, long sunsetHint) {

  public SuiteRule {
    Objects.requireNonNull(suite, "suite");
    Objects.requireNonNull(state, "state");
  }
}
