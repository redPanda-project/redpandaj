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
 * newer policy {@link #accept} is given (spec section 6.2). The effective and the stored epoch
 * never decrease, and a policy is stored before it takes effect.
 *
 * <p>While it is unknown what is stored, because {@link PolicyStore#load} or {@link
 * PolicyStore#save} failed, the store is read again before anything is written to it.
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
  private boolean storeUnknown;
  private StoredPolicy stored = StoredPolicy.NONE;
  private Optional<PolicyDecision> storedRejection = Optional.empty();

  /**
   * @throws IllegalStateException if the embedded baseline is not acceptable under its own root,
   *     which is an error of the build
   */
  public PolicyService(SuiteRegistry registry, TrustedRoot root, PolicyStore store) {
    this.registry = Objects.requireNonNull(registry, "registry");
    this.store = Objects.requireNonNull(store, "store");
    this.verifier = new PolicyVerifier(registry, root);
    this.testnetRoot = root.profile().testnet();
    PolicyVerifier.Verification baseline =
        verifier.verify(root.signedBaseline(), Optional.empty(), watch);
    this.current =
        applied(
            baseline
                .verified()
                .orElseThrow(
                    () ->
                        new IllegalStateException(
                            "embedded baseline policy rejected: " + baseline.decision())));
    synchronized (this) {
      storeUnknown = true;
      readStore();
    }
  }

  private AppliedPolicy applied(PolicyVerifier.Verified verified) {
    return new AppliedPolicy(registry, verified, testnetRoot);
  }

  /**
   * Reads the store and takes its policy over unless the effective one is newer. Of two policies of
   * one epoch the stored one is kept. Writes nothing.
   *
   * @return false if the store could not be read
   */
  private boolean readStore() {
    Optional<byte[]> bytes;
    try {
      bytes = store.load();
    } catch (PolicyStoreException e) {
      stored = StoredPolicy.UNREADABLE;
      return false;
    }
    storeUnknown = false;
    storedRejection = Optional.empty();
    if (bytes.isEmpty()) {
      stored = StoredPolicy.NONE;
      return true;
    }
    PolicyVerifier.Verification result = verifier.verify(bytes.get(), Optional.empty(), watch);
    if (result.verified().isEmpty()) {
      stored = StoredPolicy.REJECTED;
      storedRejection = Optional.of(result.decision());
      return true;
    }
    PolicyVerifier.Verified verified = result.verified().get();
    long epoch = verified.content().epoch();
    if (epoch < current.epoch()) {
      stored = StoredPolicy.OUTDATED;
      return true;
    }
    if (epoch == current.epoch()
        && !Arrays.equals(verified.content().bytes(), current.content().bytes())) {
      reportEquivocation(epoch);
    }
    current = applied(verified);
    stored = StoredPolicy.IN_USE;
    return true;
  }

  private void reportEquivocation(long epoch) {
    watch.claim(epoch);
    watch.found(epoch);
  }

  /** Judges a {@code SignedPolicy} from anywhere and applies it if it is newer. */
  public PolicyDecision accept(byte[] signedPolicy) {
    // signatures are verified outside the monitor
    PolicyVerifier.Verification result =
        verifier.verify(signedPolicy.clone(), Optional.of(current.content()), watch);
    if (result.verified().isEmpty()) {
      return result.decision();
    }
    return store(result.verified().get());
  }

  private synchronized PolicyDecision store(PolicyVerifier.Verified verified) {
    if (storeUnknown && !readStore()) {
      return PolicyDecision.NOT_STORED;
    }
    // another policy may have taken effect meanwhile
    long epoch = verified.content().epoch();
    if (epoch < current.epoch()) {
      return PolicyDecision.LOWER_EPOCH;
    }
    if (epoch == current.epoch()) {
      if (Arrays.equals(verified.content().bytes(), current.content().bytes())) {
        return PolicyDecision.SAME;
      }
      reportEquivocation(epoch);
      return PolicyDecision.EQUIVOCATION;
    }
    // stays set if save throws, which may leave either policy behind
    storeUnknown = true;
    try {
      store.save(verified.signedPolicy());
    } catch (PolicyStoreException e) {
      return PolicyDecision.NOT_STORED;
    }
    storeUnknown = false;
    current = applied(verified);
    stored = StoredPolicy.IN_USE;
    storedRejection = Optional.empty();
    return PolicyDecision.APPLIED;
  }

  /** The policy in effect now; it does not change. */
  public AppliedPolicy current() {
    return current;
  }

  /** The {@code SignedPolicy} in effect, to pass on. */
  public byte[] signedPolicy() {
    return current.signedPolicy();
  }

  public Optional<Equivocation> equivocation() {
    return watch.latest();
  }

  public synchronized StoredPolicy storedPolicy() {
    return stored;
  }

  /** Why the stored policy was {@link StoredPolicy#REJECTED}. */
  public synchronized Optional<PolicyDecision> storedRejection() {
    return storedRejection;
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
