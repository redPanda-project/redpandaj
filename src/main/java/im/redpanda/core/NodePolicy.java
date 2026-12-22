package im.redpanda.core;

import im.redpanda.crypto.policy.AppliedPolicy;
import im.redpanda.crypto.policy.Equivocation;
import im.redpanda.crypto.policy.PolicyDecision;
import im.redpanda.crypto.policy.PolicyService;
import im.redpanda.crypto.policy.PolicyView;
import im.redpanda.crypto.policy.StoredPolicy;
import java.util.Optional;
import lombok.extern.slf4j.Slf4j;

/**
 * The crypto policy of this node, and the only way to hand it a new one. Writes the log lines about
 * it; they name epochs and layers, never the content of a policy.
 *
 * <p>{@link #accept} blocks for signature verification and the disk: never call it on the selector
 * thread. The caller bounds rate and concurrency.
 */
@Slf4j
public final class NodePolicy {

  private final PolicyService service;

  // guarded by this
  private AppliedPolicy reported;
  private long reportedSuspicion;
  private long reportedProof;
  private boolean storeFailureReported;

  NodePolicy(PolicyService service) {
    this.service = service;
    this.reported = service.current();
    logStart();
  }

  private synchronized void logStart() {
    StoredPolicy stored = service.storedPolicy();
    String origin =
        stored == StoredPolicy.IN_USE ? "the stored policy" : "the baseline of the root";
    log.info("crypto policy epoch {} in effect, from {}", reported.epoch(), origin);
    // no switch: protocol code does not switch over the types of the crypto core
    if (stored == StoredPolicy.REJECTED) {
      log.warn(
          "the stored crypto policy is not acceptable ({}); it is ignored and kept",
          service.storedRejection().map(Enum::name).orElse("unknown"));
    } else if (stored == StoredPolicy.UNSUPPORTED) {
      log.warn(
          "the stored crypto policy is signed by the root but not supported by this build ({}); it"
              + " is kept, and only a newer epoch replaces it",
          service.storedRejection().map(Enum::name).orElse("unknown"));
    } else if (stored == StoredPolicy.UNREADABLE) {
      log.warn("the crypto policy file cannot be read; it is read again before any write");
    } else if (stored == StoredPolicy.OUTDATED) {
      log.info("the stored crypto policy is older and not used");
    } else if (stored == StoredPolicy.NONE) {
      log.info("no crypto policy stored");
    } else {
      log.info("the stored crypto policy is in use");
    }
    reportEquivocation();
    reportUnusableLayers();
  }

  /** See {@link PolicyService#accept}. */
  public PolicyDecision accept(byte[] signedPolicy) {
    PolicyDecision decision = service.accept(signedPolicy);
    report(decision);
    return decision;
  }

  private synchronized void report(PolicyDecision decision) {
    // whatever the answer says: a pending or a stored policy may have taken effect as well
    AppliedPolicy current = service.current();
    if (current != reported) {
      reported = current;
      storeFailureReported = false;
      log.info("crypto policy epoch {} applied", current.epoch());
      reportUnusableLayers();
    }
    reportEquivocation();
    if (decision == PolicyDecision.NOT_STORED) {
      if (!storeFailureReported) {
        storeFailureReported = true;
        log.warn("the crypto policy store failed; no newer policy is applied");
      }
    } else if (decision != PolicyDecision.APPLIED) {
      log.debug("crypto policy not applied: {}", decision);
    }
  }

  /** One line per epoch for the suspicion and one for the proof. */
  private void reportEquivocation() {
    Optional<Equivocation> seen = service.equivocation();
    if (seen.isEmpty()) {
      return;
    }
    long epoch = seen.get().epoch();
    if (seen.get().proven()) {
      if (epoch != reportedProof) {
        reportedProof = epoch;
        reportedSuspicion = epoch;
        log.error(
            "two different, validly signed crypto policies of epoch {} exist; keeping the one in"
                + " effect, a new epoch is needed",
            epoch);
      }
    } else if (epoch != reportedSuspicion) {
      reportedSuspicion = epoch;
      log.warn(
          "another crypto policy of epoch {} with a valid first root signature has been seen; not"
              + " all of its signatures have verified",
          epoch);
    }
  }

  private void reportUnusableLayers() {
    if (updateRequired()) {
      log.error(
          "FATAL: the crypto policy leaves no usable {} suite, update required",
          service.unusableLayers());
    }
  }

  /** Whether the policy in effect leaves a layer without a suite this build can use. */
  public boolean updateRequired() {
    return !service.unusableLayers().isEmpty();
  }

  public PolicyView view() {
    return service;
  }

  /** The {@code SignedPolicy} in effect, to pass on. */
  public byte[] signedPolicy() {
    return service.signedPolicy();
  }
}
