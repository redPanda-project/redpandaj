package im.redpanda.routing;

import im.redpanda.ops.Log;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.concurrent.locks.ReentrantLock;

public class GMStoreManager {

  public static final long REMOVE_AFTER_MILLISECONDS = 1000L * 60L * 5L;
  private static final HashMap<GarlicMessage, Long> entries = new HashMap<>();

  /**
   * MS04: seen Flaschenpost v2 packet ids, same 5-minute window. A pure dedup cache for identical
   * packets — it stops replays and routing loops of the unchanged packet; peeled forwards carry a
   * fresh packet_id and are bounded by the layer count instead (see {@code GarlicRouter}).
   *
   * <p>{@code v2LayerEntries} (T210) holds the layer keys, ephemeral public key + nonce, of layers
   * addressed to this node; a key is recorded only after its layer authenticated.
   */
  private static final HashMap<Integer, Long> v2Entries = new HashMap<>();

  private static final HashMap<LayerKey, Long> v2LayerEntries = new HashMap<>();

  private static final ReentrantLock lock = new ReentrantLock();

  /** Value-based map key over the layer key bytes (arrays have identity equality). */
  private record LayerKey(byte[] bytes) {
    @Override
    public boolean equals(Object o) {
      return o instanceof LayerKey other && Arrays.equals(bytes, other.bytes);
    }

    @Override
    public int hashCode() {
      return Arrays.hashCode(bytes);
    }

    @Override
    public String toString() {
      return "LayerKey[" + bytes.length + " bytes]";
    }
  }

  public static boolean put(GarlicMessage gm) {
    lock.lock();
    try {
      Long put = entries.put(gm, System.currentTimeMillis());
      return put != null;
    } finally {
      lock.unlock();
    }
  }

  /**
   * Marks a Flaschenpost v2 {@code packet_id} as seen.
   *
   * @return {@code true} if the packet id was already present (duplicate — drop the packet)
   */
  public static boolean putV2(int packetId) {
    lock.lock();
    try {
      Long put = v2Entries.put(packetId, System.currentTimeMillis());
      return put != null;
    } finally {
      lock.unlock();
    }
  }

  /**
   * Marks an authenticated Flaschenpost v2 layer as seen, keyed on its {@link
   * FlaschenpostV2#layerReplayKey() ephemeral public key + nonce}. Call only after the layer
   * decrypted successfully, so unauthenticated packets never create an entry.
   *
   * @return {@code true} if the layer key was already present (duplicate — drop the packet)
   */
  static boolean putV2Layer(byte[] layerKey) {
    LayerKey key = new LayerKey(layerKey.clone());
    lock.lock();
    try {
      Long put = v2LayerEntries.put(key, System.currentTimeMillis());
      return put != null;
    } finally {
      lock.unlock();
    }
  }

  /** Number of recorded layer keys. Package-private for tests. */
  static int layerEntryCount() {
    lock.lock();
    try {
      return v2LayerEntries.size();
    } finally {
      lock.unlock();
    }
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

      removeExpired(entries, currentTimeMillis);
      removeExpired(v2Entries, currentTimeMillis);
      removeExpired(v2LayerEntries, currentTimeMillis);

      Log.put(
          "remaining entries in GMStoreManager after cleanup: %d v2: %d v2 layers: %d"
              .formatted(entries.size(), v2Entries.size(), v2LayerEntries.size()),
          0);
    } finally {
      lock.unlock();
    }
  }

  private static void removeExpired(HashMap<?, Long> map, long currentTimeMillis) {
    Iterator<? extends Map.Entry<?, Long>> iterator = map.entrySet().iterator();
    while (iterator.hasNext()) {
      if (currentTimeMillis - iterator.next().getValue() > REMOVE_AFTER_MILLISECONDS) {
        iterator.remove();
      }
    }
  }
}
