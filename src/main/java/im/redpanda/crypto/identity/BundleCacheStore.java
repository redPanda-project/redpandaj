package im.redpanda.crypto.identity;

/** Port: keeps the bundle cache across restarts. */
public interface BundleCacheStore {

  /** Empty if nothing readable is stored: the cache can always be fetched again. */
  BundleCacheSnapshot load();

  void save(BundleCacheSnapshot snapshot) throws StoreException;
}
