package im.redpanda.core;

import im.redpanda.crypto.policy.AppliedPolicy;
import im.redpanda.crypto.policy.Equivocation;
import im.redpanda.crypto.policy.PolicyDecision;
import im.redpanda.crypto.policy.PolicyResult;
import im.redpanda.crypto.policy.PolicyService;
import im.redpanda.crypto.policy.PolicyView;
import im.redpanda.crypto.policy.StoredPolicy;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.function.Consumer;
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
  private final Set<StoredPolicy> reportedStored = EnumSet.noneOf(StoredPolicy.class);
  private final List<Consumer<AppliedPolicy>> listeners = new ArrayList<>();
  private final Queue<Notice> notices = new ArrayDeque<>();
  private boolean delivering;

  /** One change and who listened when it was noticed. */
  private record Notice(AppliedPolicy policy, List<Consumer<AppliedPolicy>> listeners) {}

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
    reportStored(stored);
    if (stored == StoredPolicy.NONE) {
      log.info("no crypto policy stored");
    } else if (stored == StoredPolicy.IN_USE) {
      log.info("the stored crypto policy is in use");
    }
    reportEquivocation();
    reportUnusableLayers();
  }

  /** Says once per state what keeps the stored policy from being used. */
  private void reportStored(StoredPolicy stored) {
    if (stored == StoredPolicy.NONE
        || stored == StoredPolicy.IN_USE
        || !reportedStored.add(stored)) {
      return;
    }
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
    }
  }

  /**
   * Registers a listener for every later change of {@link #current()}, whatever causes it. Each is
   * told once, in the order of the changes, with no lock of this object held; changes that follow
   * one another before they are noticed are told as the last of them. A listener runs on a thread
   * that hands a policy in, so it must only queue work. What it throws is logged and ignored.
   *
   * @return the policy the listener starts from: it is told of every change after this one
   */
  public synchronized AppliedPolicy addListener(Consumer<AppliedPolicy> listener) {
    listeners.add(listener);
    return reported;
  }

  /** Tells the listeners; only one thread at a time, so that the order is kept. */
  private void deliver() {
    while (true) {
      Notice notice;
      synchronized (this) {
        if (delivering || notices.isEmpty()) {
          return;
        }
        notice = notices.remove();
        delivering = true;
      }
      try {
        for (Consumer<AppliedPolicy> listener : notice.listeners()) {
          tell(listener, notice.policy());
        }
      } finally {
        synchronized (this) {
          delivering = false;
        }
      }
    }
  }

  private static void tell(Consumer<AppliedPolicy> listener, AppliedPolicy policy) {
    try {
      listener.accept(policy);
    } catch (RuntimeException | Error e) {
      log.warn("a listener of the crypto policy failed", e);
    }
  }

  /** See {@link PolicyService#accept}. */
  public PolicyResult accept(byte[] signedPolicy) {
    PolicyResult result = service.accept(signedPolicy);
    report(result.decision());
    deliver();
    return result;
  }

  /** See {@link PolicyService#retryPending}. */
  public void retryPending() {
    service.retryPending().ifPresent(this::report);
    deliver();
  }

  private synchronized void report(PolicyDecision decision) {
    // whatever the answer says: a pending or a stored policy may have taken effect as well
    AppliedPolicy current = service.current();
    if (current != reported) {
      reported = current;
      notices.add(new Notice(current, List.copyOf(listeners)));
      reportedStored.clear();
      log.info("crypto policy epoch {} applied", current.epoch());
      reportUnusableLayers();
    }
    reportStored(service.storedPolicy());
    reportEquivocation();
    if (decision == PolicyDecision.NOT_STORED) {
      if (!storeFailureReported) {
        storeFailureReported = true;
        log.warn("the crypto policy store failed; no newer policy is applied");
      }
      return;
    }
    // some answers are given without touching the store and say nothing about it
    if (decision != PolicyDecision.TOO_LARGE
        && decision != PolicyDecision.MALFORMED
        && decision != PolicyDecision.BELOW_FLOOR
        && decision != PolicyDecision.WRONG_ROOT) {
      storeFailureReported = false;
    }
    if (decision != PolicyDecision.APPLIED) {
      log.debug("crypto policy not applied: {}", decision);
    }
  }

  /** One line per epoch for the suspicion and one for the proof, both errors. */
  private void reportEquivocation() {
    Optional<Equivocation> proof = service.provenEquivocation();
    if (proof.isPresent() && proof.get().epoch() != reportedProof) {
      reportedProof = proof.get().epoch();
      log.error(
          "two different, validly signed crypto policies of epoch {} exist; keeping the one in"
              + " effect, a new epoch is needed",
          reportedProof);
    }
    Optional<Equivocation> seen = service.equivocation();
    if (seen.isPresent() && !seen.get().proven() && seen.get().epoch() != reportedSuspicion) {
      reportedSuspicion = seen.get().epoch();
      log.error(
          "another crypto policy of epoch {} with a valid first root signature has been seen; not"
              + " all of its signatures have verified",
          reportedSuspicion);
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

  /** The policy in effect now as one fixed state, for a whole handshake. */
  public AppliedPolicy current() {
    return service.current();
  }

  /** The {@code SignedPolicy} in effect, to pass on. */
  public byte[] signedPolicy() {
    return service.signedPolicy();
  }
}
