package im.redpanda.crypto.policy;

import java.util.Optional;

/** Port: the one place where the node keeps the newest signed policy it applied. */
public interface PolicyStore {

  /**
   * No policy is larger than this, whatever the limits of a build. An adapter reads up to here, so
   * that a policy written by a later release with wider limits is still handed over.
   */
  int MAX_STORED_BYTES = 1 << 20;

  /**
   * The stored {@code SignedPolicy}, not verified.
   *
   * @return empty if nothing is stored. Something that is there but holds no readable policy is no
   *     bytes at all, so that it is judged and reported as rejected
   * @throws PolicyStoreException if it cannot be read just now, so that it is unknown what is
   *     stored
   */
  Optional<byte[]> load() throws PolicyStoreException;

  /**
   * Replaces the stored policy as a whole, durably when this returns.
   *
   * @throws PolicyStoreException if it failed; the old or the new policy is then stored, never a
   *     mixture, and the new one is not reliably durable
   */
  void save(byte[] signedPolicy) throws PolicyStoreException;
}
