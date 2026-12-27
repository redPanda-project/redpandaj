package im.redpanda.crypto.policy;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.Layer;
import im.redpanda.crypto.SuiteId;
import im.redpanda.crypto.suite.SuiteRegistry;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Holds the policy in effect: the newer of the embedded baseline and the stored one, then whatever
 * newer policy {@link #accept} is given (spec section 6.2).
 *
 * <p><b>State.</b>
 *
 * <ul>
 *   <li>The <i>effective</i> policy: the baseline or one that is stored.
 *   <li>A <i>pending</i> one: verified and newer, but not known to be stored. It takes effect once
 *       it has been written, which every {@link #accept} tries first.
 *   <li>Whether it is <i>unknown what is stored</i>, because reading or writing failed. Then the
 *       store is read before anything is verified or written.
 *   <li>The epoch of an <i>unsupported</i> stored policy, which only a higher one replaces.
 * </ul>
 *
 * <p>Two different, fully verified policies of one epoch are the proof of an equivocation. It is
 * recorded in these cases:
 *
 * <ul>
 *   <li>A stored policy that is read differs from the one of its epoch that is in effect or
 *       pending.
 *   <li>A policy handed in differs from the effective one of its epoch and {@link
 *       EquivocationWatch} lets it be verified in full.
 *   <li>A policy of a higher epoch is handed in and verified, and by then another one of its epoch
 *       has been taken: in effect, pending, or stored in a form this build cannot use.
 * </ul>
 *
 * <p>Not every pair is found. A policy handed in with the epoch of an unsupported stored one above
 * the effective epoch is answered {@code SUPERSEDED} without a check, and while a pending policy
 * cannot be stored nothing handed in is verified. The proof is held in memory only: after a restart
 * it is gone until one of the cases occurs again.
 *
 * <p>A policy is stored before it takes effect and the stored epoch never decreases. Within one run
 * the effective epoch never decreases; a restart starts from what the store then holds. A baseline
 * is not stored: after going back to a build with an older baseline, the stored policy or that
 * baseline applies until a peer delivers the newer one.
 *
 * <p>Thread safe. As a {@link PolicyView} it answers for the policy in effect at the moment of each
 * call; take {@link #current()} where several answers must agree. The constructor and {@link
 * #accept} block for signature verification and the store: never call them on the selector thread.
 * The caller bounds rate and concurrency.
 */
public final class PolicyService implements PolicyView {

  private final SuiteRegistry registry;
  private final PolicyStore store;
  private final PolicyVerifier verifier;
  private final boolean testnetRoot;
  private final EquivocationWatch watch = new EquivocationWatch();

  private volatile AppliedPolicy current;

  // guarded by this
  private PolicyVerifier.Verified pending;
  private boolean storeUnknown = true;
  private boolean unreadable; // the last read failed
  private byte[] judged; // the stored bytes the three fields below are about
  private StoredPolicy stored = StoredPolicy.NONE;
  private Optional<PolicyDecision> storedRejection = Optional.empty();
  private long unsupportedEpoch;
  private byte[] unsupportedPolicy; // the signed bytes of the policy of that epoch

  /**
   * @throws IllegalStateException if the embedded baseline is not acceptable under its own root,
   *     which is an error of the build
   */
  public PolicyService(SuiteRegistry registry, TrustedRoot root, PolicyStore store) {
    this.registry = Objects.requireNonNull(registry, "registry");
    this.store = Objects.requireNonNull(store, "store");
    this.verifier = new PolicyVerifier(registry, root);
    this.testnetRoot = root.profile().testnet();
    PolicyVerifier.Verification baseline = verifier.verify(root.signedBaseline(), watch);
    this.current =
        applied(
            baseline
                .verified()
                .orElseThrow(
                    () ->
                        new IllegalStateException(
                            "embedded baseline policy rejected: " + baseline.decision())));
    synchronized (this) {
      readStore(true);
    }
  }

  private AppliedPolicy applied(PolicyVerifier.Verified verified) {
    return new AppliedPolicy(registry, verified, testnetRoot);
  }

  /**
   * Verifies a signed policy and, if it is newer than the effective one, stores it and puts it into
   * effect. May also put a policy into effect that was not handed in, a pending or a stored one,
   * whatever the answer: compare {@link #current()}.
   *
   * <p>What size, envelope, epoch range, epoch floor or root profile rule out is refused without
   * touching the store. Otherwise costs at most one verification per signature of the root, plus
   * the cheap one again for a policy of the effective epoch, and after a failure of the store those
   * of a stored policy not seen before. A policy that failed is not remembered: the caller bounds
   * the rate. It does so for a failing store too: while nothing can be stored, a policy that passes
   * the checks of its header, signed or not, is enough for another attempt; the store bounds how
   * often it writes.
   *
   * @param signedPolicy a {@code SignedPolicy} from anybody
   */
  public PolicyResult accept(byte[] signedPolicy) {
    PolicyVerifier.Candidate candidate;
    try {
      candidate = verifier.screen(signedPolicy.clone());
    } catch (PolicyException e) {
      return new PolicyResult(e.decision(), 0);
    }
    return new PolicyResult(judge(candidate), candidate.epoch());
  }

  /**
   * Tries again to write a policy that is waiting to be stored, which puts it into effect. Blocks
   * for the store.
   *
   * @return empty if none is waiting, otherwise {@code APPLIED} or {@code NOT_STORED}
   */
  public synchronized Optional<PolicyDecision> retryPending() {
    if (pending == null) {
      return Optional.empty();
    }
    return Optional.of(settle() ? PolicyDecision.APPLIED : PolicyDecision.NOT_STORED);
  }

  private PolicyDecision judge(PolicyVerifier.Candidate candidate) {
    Optional<PolicyDecision> refused = verifier.refusedByHeader(candidate);
    if (refused.isPresent()) {
      return refused.get();
    }
    long unsupported;
    synchronized (this) {
      if (!settle()) {
        return PolicyDecision.NOT_STORED;
      }
      unsupported = unsupportedEpoch;
    }
    PolicyVerifier.Verification result =
        verifier.verify(candidate, Optional.of(current.content()), unsupported, watch);
    if (result.verified().isEmpty()) {
      return result.decision();
    }
    return store(result.verified().get());
  }

  /** Reads the store if it is unknown what is stored and writes what is pending. */
  private synchronized boolean settle() {
    if (storeUnknown && !readStore(false)) {
      return false;
    }
    return pending == null || commit();
  }

  /** Takes a fully verified policy; another one may have been taken meanwhile. */
  private synchronized PolicyDecision store(PolicyVerifier.Verified verified) {
    boolean readable = !storeUnknown || readStore(false);
    long epoch = verified.content().epoch();
    byte[] bytes = verified.content().bytes();
    // the other one may have been taken while this one was verified
    if (anotherOfItsEpoch(epoch, bytes, current.content())
        || pending != null && anotherOfItsEpoch(epoch, bytes, pending.content())
        || epoch == unsupportedEpoch && !Arrays.equals(bytes, unsupportedPolicy)) {
      watch.proven(epoch);
      return PolicyDecision.EQUIVOCATION;
    }
    PolicyContent newest = pending != null ? pending.content() : current.content();
    if (epoch <= unsupportedEpoch || epoch < newest.epoch()) {
      return PolicyDecision.SUPERSEDED;
    }
    if (epoch > newest.epoch()) {
      pending = verified;
    } else if (pending == null) {
      return PolicyDecision.SAME;
    }
    return readable && commit() ? PolicyDecision.APPLIED : PolicyDecision.NOT_STORED;
  }

  private static boolean anotherOfItsEpoch(long epoch, byte[] bytes, PolicyContent held) {
    return epoch == held.epoch() && !Arrays.equals(bytes, held.bytes());
  }

  /** Writes the pending policy and puts it into effect. */
  private boolean commit() {
    // stays set if save throws, which may leave either policy behind
    storeUnknown = true;
    byte[] wire = pending.signedPolicy();
    try {
      store.save(wire);
    } catch (PolicyStoreException e) {
      return false;
    }
    storeUnknown = false;
    unreadable = false;
    current = applied(pending);
    pending = null;
    judged = wire;
    stored = StoredPolicy.IN_USE;
    storedRejection = Optional.empty();
    unsupportedEpoch = 0;
    return true;
  }

  /**
   * Reads the store. At the start its policy takes effect unless the effective one is newer; later
   * a newer one is only pending, to be written again first. Of two policies of one epoch the stored
   * one is kept. Writes nothing; bytes judged before are not verified again.
   *
   * @return false if the store could not be read
   */
  private boolean readStore(boolean atStart) {
    Optional<byte[]> loaded;
    try {
      loaded = store.load();
    } catch (PolicyStoreException e) {
      unreadable = true;
      return false;
    }
    unreadable = false;
    byte[] bytes = loaded.orElse(null);
    if (bytes != null
        && (Arrays.equals(bytes, judged)
            || pending != null && Arrays.equals(bytes, pending.signedPolicy()))) {
      storeUnknown = false;
      return true;
    }
    // until the bytes are judged, it stays unknown what is stored
    storeUnknown = true;
    judged = null;
    storedRejection = Optional.empty();
    unsupportedEpoch = 0;
    if (bytes == null) {
      stored = StoredPolicy.NONE;
    } else {
      judgeStored(bytes, atStart);
    }
    judged = bytes;
    storeUnknown = false;
    return true;
  }

  private void judgeStored(byte[] bytes, boolean atStart) {
    PolicyVerifier.Verification result = verifier.verify(bytes, watch);
    if (result.verified().isEmpty()) {
      stored = StoredPolicy.REJECTED;
      storedRejection = Optional.of(result.decision());
      if (result.decision() == PolicyDecision.TOO_LARGE
          || result.decision() == PolicyDecision.MALFORMED) {
        verifier.signed(bytes).ifPresent(this::keepUnsupported);
      }
      return;
    }
    PolicyVerifier.Verified verified = result.verified().get();
    long epoch = verified.content().epoch();
    if (epoch < current.epoch()) {
      stored = StoredPolicy.OUTDATED;
      return;
    }
    if (epoch == current.epoch()) {
      if (!Arrays.equals(verified.content().bytes(), current.content().bytes())) {
        watch.proven(epoch);
        current = applied(verified);
      }
    } else if (atStart) {
      current = applied(verified);
    } else {
      if (pending == null || epoch >= pending.content().epoch()) {
        if (pending != null
            && anotherOfItsEpoch(epoch, verified.content().bytes(), pending.content())) {
          watch.proven(epoch);
        }
        pending = verified;
      }
      return;
    }
    stored = StoredPolicy.IN_USE;
  }

  /**
   * Takes note of a stored policy this build cannot use. Unless the effective one is newer anyway,
   * only a higher epoch may replace it. Another policy of the effective or the pending epoch is a
   * proof.
   */
  private void keepUnsupported(PolicyVerifier.Signed signed) {
    long epoch = signed.epoch();
    if (epoch < current.epoch()) {
      stored = StoredPolicy.OUTDATED;
      storedRejection = Optional.empty();
      return;
    }
    if (epoch == current.epoch() && !Arrays.equals(signed.policy(), current.content().bytes())) {
      watch.proven(epoch);
    }
    stored = StoredPolicy.UNSUPPORTED;
    unsupportedEpoch = epoch;
    unsupportedPolicy = signed.policy();
    if (pending != null && pending.content().epoch() <= epoch) {
      if (anotherOfItsEpoch(epoch, unsupportedPolicy, pending.content())) {
        watch.proven(epoch);
      }
      pending = null;
    }
  }

  /** The policy in effect now; it does not change. */
  public AppliedPolicy current() {
    return current;
  }

  /** The {@code SignedPolicy} in effect, to pass on. */
  public byte[] signedPolicy() {
    return current.signedPolicy();
  }

  /** The other policy of the highest epoch one was seen of, proven or only suspected. */
  public Optional<Equivocation> equivocation() {
    return watch.latest();
  }

  /** The proof of the highest epoch; it stays when a later epoch is only suspected. */
  public Optional<Equivocation> provenEquivocation() {
    return watch.lastProof();
  }

  public synchronized StoredPolicy storedPolicy() {
    return unreadable ? StoredPolicy.UNREADABLE : stored;
  }

  /** Why the stored policy is {@link StoredPolicy#REJECTED} or {@link StoredPolicy#UNSUPPORTED}. */
  public synchronized Optional<PolicyDecision> storedRejection() {
    return unreadable ? Optional.empty() : storedRejection;
  }

  @Override
  public SuiteState stateOf(SuiteId suite) {
    return current.stateOf(suite);
  }

  @Override
  public List<SuiteId> preferenceOrder(Layer layer) {
    return current.preferenceOrder(layer);
  }

  @Override
  public List<SuiteId> acceptanceOrder(Layer layer) {
    return current.acceptanceOrder(layer);
  }

  @Override
  public boolean accepts(SuiteId suite) {
    return current.accepts(suite);
  }

  @Override
  public boolean acceptsSigSet(List<AlgId> algIds) {
    return current.acceptsSigSet(algIds);
  }

  @Override
  public List<Layer> unusableLayers() {
    return current.unusableLayers();
  }

  @Override
  public long epoch() {
    return current.epoch();
  }

  @Override
  public boolean testnetRoot() {
    return testnetRoot;
  }
}
