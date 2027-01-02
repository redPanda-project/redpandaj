package im.redpanda.routing;

import im.redpanda.ops.Log;
import java.util.HashMap;
import java.util.concurrent.locks.ReentrantLock;

public class GMStoreManager {

  public static final long REMOVE_AFTER_MILLISECONDS = 1000L * 60L * 5L;
  private static final HashMap<GarlicMessage, Long> entries = new HashMap<>();

  /** The Flaschenpost v2 packets seen by protocol 23, see {@link SeenPackets}. */
  private static final SeenPackets v2 = new SeenPackets();

  private static final ReentrantLock lock = new ReentrantLock();

  public static boolean put(GarlicMessage gm) {
    lock.lock();
    try {
      Long put = entries.put(gm, System.currentTimeMillis());
      return put != null;
    } finally {
      lock.unlock();
    }
  }

  /** {@link SeenPackets#putPacket}. */
  public static boolean putV2(int packetId) {
    return v2.putPacket(packetId);
  }

  /** {@link SeenPackets#putLayer}. */
  static boolean putV2Layer(byte[] layerKey) {
    return v2.putLayer(layerKey);
  }

  /** Number of recorded layer keys. Package-private for tests. */
  static int layerEntryCount() {
    return v2.layerCount();
  }

  public static void cleanUp() {
    cleanUp(System.currentTimeMillis());
  }

  /**
   * Removes all entries older than {@link #REMOVE_AFTER_MILLISECONDS} at {@code currentTimeMillis}.
   * Package-private so tests can advance the clock without waiting.
   */
  static void cleanUp(long currentTimeMillis) {
    lock.lock();
    try {

      SeenPackets.removeExpired(entries, currentTimeMillis);
      v2.cleanUp(currentTimeMillis);

      Log.put(
          "remaining entries in GMStoreManager after cleanup: %d v2: %d v2 layers: %d"
              .formatted(entries.size(), v2.packetCount(), v2.layerCount()),
          0);
    } finally {
      lock.unlock();
    }
  }
}
