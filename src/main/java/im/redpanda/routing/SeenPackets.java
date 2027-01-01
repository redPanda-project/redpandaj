package im.redpanda.routing;

import java.util.Arrays;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.concurrent.locks.ReentrantLock;

/**
 * The Flaschenpost v2 packets and layers a node has seen, each for {@link
 * GMStoreManager#REMOVE_AFTER_MILLISECONDS}.
 *
 * <p>Protocol 24 has one per node, held by its {@code ServerContext}; protocol 23 uses the one of
 * {@link GMStoreManager}.
 */
public final class SeenPackets {

  private final Map<Integer, Long> packets = new HashMap<>();
  private final Map<LayerKey, Long> layers = new HashMap<>();
  private final ReentrantLock lock = new ReentrantLock();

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

  /**
   * Marks a Flaschenpost v2 {@code packet_id} as seen. It stops identical copies and routing loops
   * of the unchanged packet; peeled forwards carry a fresh id and are bounded by the layer count,
   * see {@link GarlicRouter}.
   *
   * @return {@code true} if the packet id was already present (duplicate — drop the packet)
   */
  boolean putPacket(int packetId) {
    lock.lock();
    try {
      return packets.put(packetId, System.currentTimeMillis()) != null;
    } finally {
      lock.unlock();
    }
  }

  /**
   * Marks an authenticated layer addressed to this node as seen, keyed on its {@link
   * FlaschenpostV2#layerReplayKey() ephemeral public key + nonce}. Call only after the layer
   * decrypted successfully, so unauthenticated packets never create an entry.
   *
   * @return {@code true} if the layer key was already present (duplicate — drop the packet)
   */
  boolean putLayer(byte[] layerKey) {
    LayerKey key = new LayerKey(layerKey.clone());
    lock.lock();
    try {
      return layers.put(key, System.currentTimeMillis()) != null;
    } finally {
      lock.unlock();
    }
  }

  int packetCount() {
    lock.lock();
    try {
      return packets.size();
    } finally {
      lock.unlock();
    }
  }

  int layerCount() {
    lock.lock();
    try {
      return layers.size();
    } finally {
      lock.unlock();
    }
  }

  /** Removes all entries older than the window at {@code currentTimeMillis}. */
  public void cleanUp(long currentTimeMillis) {
    lock.lock();
    try {
      removeExpired(packets, currentTimeMillis);
      removeExpired(layers, currentTimeMillis);
    } finally {
      lock.unlock();
    }
  }

  static void removeExpired(Map<?, Long> map, long currentTimeMillis) {
    Iterator<? extends Map.Entry<?, Long>> iterator = map.entrySet().iterator();
    while (iterator.hasNext()) {
      if (currentTimeMillis - iterator.next().getValue()
          > GMStoreManager.REMOVE_AFTER_MILLISECONDS) {
        iterator.remove();
      }
    }
  }
}
