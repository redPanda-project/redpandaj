package im.redpanda.core;

import im.redpanda.crypto.policy.PolicyStore;
import im.redpanda.crypto.policy.PolicyStoreException;
import java.time.Duration;
import java.util.Optional;
import java.util.function.LongSupplier;

/**
 * A policy store that writes no sooner than {@link #PAUSE} after a write that failed; until then
 * {@link #save} fails without touching the store. Whoever hands in a policy can cause a write
 * attempt while nothing can be stored, and this bounds how often.
 */
final class PacedPolicyStore implements PolicyStore {

  static final Duration PAUSE = Duration.ofSeconds(5);

  private final PolicyStore store;
  private final LongSupplier nanoClock;

  // guarded by this
  private boolean failed;
  private long failedNanos;

  PacedPolicyStore(PolicyStore store, LongSupplier nanoClock) {
    this.store = store;
    this.nanoClock = nanoClock;
  }

  @Override
  public Optional<byte[]> load() throws PolicyStoreException {
    return store.load();
  }

  @Override
  public synchronized void save(byte[] signedPolicy) throws PolicyStoreException {
    if (failed && nanoClock.getAsLong() - failedNanos < PAUSE.toNanos()) {
      throw new PolicyStoreException("the last write failed; not trying again yet");
    }
    boolean written = false;
    try {
      store.save(signedPolicy);
      written = true;
    } finally {
      failed = !written;
      failedNanos = nanoClock.getAsLong();
    }
  }
}
