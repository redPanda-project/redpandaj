package im.redpanda.crypto.policy;

import java.util.Optional;

/** Port: the one place where the node keeps the newest signed policy it applied. */
public interface PolicyStore {

  /**
   * The stored {@code SignedPolicy}, not verified.
   *
   * @return empty if nothing usable is stored
   * @throws PolicyStoreException if it cannot be read just now, so that it is unknown what is
   *     stored
   */
  Optional<byte[]> load() throws PolicyStoreException;

  /**
   * Replaces the stored policy, durably when this returns.
   *
   * @throws PolicyStoreException if it may or may not have been written
   */
  void save(byte[] signedPolicy) throws PolicyStoreException;
}
