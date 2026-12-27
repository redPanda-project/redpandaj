package im.redpanda.core;

import im.redpanda.crypto.identity.BundleCacheSnapshot;
import im.redpanda.crypto.identity.BundleCacheStore;
import im.redpanda.crypto.identity.BundleVerifier;
import im.redpanda.crypto.identity.StoreException;
import lombok.extern.slf4j.Slf4j;

/**
 * Keeps what the {@link BundleVerifier} knows about other identities across restarts, above all the
 * highest {@code seq} of each. Blocks for signatures and the disk: never call it on the selector
 * thread.
 */
@Slf4j
public final class BundleCacheKeeper {

  private final BundleVerifier verifier;
  private final BundleCacheStore store;

  private volatile boolean restored;

  /** The {@link BundleVerifier#changeCount()} the store is up to date with; guarded by this. */
  private long saved;

  BundleCacheKeeper(BundleVerifier verifier, BundleCacheStore store) {
    this.verifier = verifier;
    this.store = store;
  }

  /** Takes over what is stored; once. */
  synchronized void restore() {
    if (restored) {
      return;
    }
    try {
      BundleCacheSnapshot stored = store.load();
      long before = verifier.changeCount();
      verifier.restore(stored);
      if (!stored.entries().isEmpty() && verifier.changeCount() == before) {
        // the store is left as it is until a bundle is verified
        log.warn(
            "dropped all {} entries of the key bundle cache: their retention has passed or they are"
                + " malformed; check the clock of this node",
            stored.entries().size());
      }
    } catch (RuntimeException | Error e) {
      // also out of memory or stack: the cache can be fetched again, and saving has to work
      log.warn("could not restore the key bundle cache, starting with an empty one", e);
    }
    saved = verifier.changeCount();
    restored = true;
  }

  /**
   * Writes the store if something has changed. Does nothing before {@link #restore()} has finished,
   * so that what is stored is not replaced by less.
   */
  void saveIfChanged() {
    if (!restored) {
      return;
    }
    synchronized (this) {
      long changes = verifier.changeCount();
      if (changes == saved) {
        return;
      }
      try {
        store.save(verifier.snapshot());
        saved = changes;
      } catch (StoreException e) {
        log.warn("could not save the key bundle cache: {}", e.getMessage());
      }
    }
  }
}
