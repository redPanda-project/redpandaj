package im.redpanda.routing;

import im.redpanda.ops.Log;
import java.util.HashMap;
import java.util.concurrent.locks.ReentrantLock;

/** The garlic messages one node has seen; each {@code ServerContext} has its own. */
public class GMStoreManager {

  public static final long REMOVE_AFTER_MILLISECONDS = 1000L * 60L * 5L;
  private final HashMap<GarlicMessage, Long> entries = new HashMap<>();

  private final ReentrantLock lock = new ReentrantLock();

  public boolean put(GarlicMessage gm) {
    lock.lock();
    try {
      Long put = entries.put(gm, System.currentTimeMillis());
      return put != null;
    } finally {
      lock.unlock();
    }
  }

  /**
   * Removes expired entries here and in the node's {@code seenPackets}. The log line counts the
   * latter on protocol 23 only; a node with protocol 24 logs zeros there.
   */
  public void cleanUp(SeenPackets seenPackets, boolean protocol24) {
    cleanUp(seenPackets, protocol24, System.currentTimeMillis());
  }

  /**
   * Removes all entries older than {@link #REMOVE_AFTER_MILLISECONDS} at {@code currentTimeMillis}.
   * Package-private so tests can advance the clock without waiting.
   */
  void cleanUp(SeenPackets seenPackets, boolean protocol24, long currentTimeMillis) {
    lock.lock();
    try {

      SeenPackets.removeExpired(entries, currentTimeMillis);
      seenPackets.cleanUp(currentTimeMillis);

      Log.put(
          "remaining entries in GMStoreManager after cleanup: %d v2: %d v2 layers: %d"
              .formatted(
                  entries.size(),
                  protocol24 ? 0 : seenPackets.packetCount(),
                  protocol24 ? 0 : seenPackets.layerCount()),
          0);
    } finally {
      lock.unlock();
    }
  }
}
