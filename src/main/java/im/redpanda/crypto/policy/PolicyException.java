package im.redpanda.crypto.policy;

import java.security.GeneralSecurityException;

/** A policy is rejected; {@link #decision()} says why. */
public final class PolicyException extends GeneralSecurityException {

  private static final long serialVersionUID = 1L;

  private final PolicyDecision decision;

  PolicyException(PolicyDecision decision) {
    super("policy rejected: " + decision);
    this.decision = decision;
  }

  PolicyException(PolicyDecision decision, Throwable cause) {
    super("policy rejected: " + decision, cause);
    this.decision = decision;
  }

  public PolicyDecision decision() {
    return decision;
  }
}
