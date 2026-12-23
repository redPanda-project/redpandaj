package im.redpanda.crypto.identity;

import java.util.Optional;

/** Port: the durable store of the node's own identity. */
public interface IdentityStore {

  /**
   * Empty only if nothing was ever stored.
   *
   * @throws StoreException if something is stored but cannot be read; the caller must then neither
   *     overwrite it nor create another identity
   */
  Optional<IdentityState> load() throws StoreException;

  /** Replaces the stored state as a whole; it is durable when this returns. */
  void save(IdentityState state) throws StoreException;
}
