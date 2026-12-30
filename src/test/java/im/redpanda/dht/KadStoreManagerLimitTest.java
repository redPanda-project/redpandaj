package im.redpanda.dht;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.ServerContext;
import im.redpanda.identity.KademliaId;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

/** The record store has a fixed upper limit in entries and in bytes. */
class KadStoreManagerLimitTest {

  private static final long ONE_DAY_MS = 1000L * 60L * 60L * 24L;
  private static final long NO_LIMIT = Long.MAX_VALUE;

  private final ServerContext serverContext = ServerContext.buildDefaultServerContext();

  /** The id at the given XOR distance from ours; a larger value is farther away. */
  private KademliaId idAt(int distance) {
    byte[] bytes = serverContext.getOwnNodeId().getBytes().clone();
    ByteBuffer buffer = ByteBuffer.wrap(bytes, bytes.length - 4, 4);
    int low = buffer.getInt(bytes.length - 4);
    buffer.putInt(low ^ distance);
    return new KademliaId(bytes);
  }

  private KadContent record(int distance, long ageMs, int contentBytes) {
    KadContent content =
        new KadContent(
            System.currentTimeMillis() - ageMs, new byte[64], new byte[contentBytes], new byte[64]);
    content.setId(idAt(distance));
    return content;
  }

  private static Object field(KadStoreManager store, String name) throws Exception {
    Field field = KadStoreManager.class.getDeclaredField(name);
    field.setAccessible(true);
    return field.get(store);
  }

  /** A copy of the store by location; protocol 23 has one record per location. */
  @SuppressWarnings("unchecked")
  private static Map<KademliaId, StoredRecord> entries(KadStoreManager store) throws Exception {
    return ((Map<StoredRecord.Key, StoredRecord>) field(store, "entries"))
        .values().stream().collect(Collectors.toMap(StoredRecord::getId, Function.identity()));
  }

  private static long cost(int contentBytes) {
    return contentBytes + 64 + 64 + KadStoreManager.ENTRY_OVERHEAD_BYTES;
  }

  @Test
  void theLimitsAreFixed() throws Exception {
    KadStoreManager store = new KadStoreManager(serverContext);
    assertThat(field(store, "maxStoreBytes")).isEqualTo(64L * 1024 * 1024);
    assertThat(field(store, "maxEntries")).isEqualTo(50_000);
    assertThat(KadStoreManager.ENTRY_OVERHEAD_BYTES).isEqualTo(256);
  }

  @Test
  void theNumberOfEntriesStaysBelowTheLimitAndNearOnesStay() throws Exception {
    KadStoreManager store = new KadStoreManager(serverContext, NO_LIMIT, 100);
    // far and near in mixed order
    for (int i = 0; i < 1000; i++) {
      assertThat(store.put(record(1 + (i * 7919) % 1000, 0, 16))).isTrue();
      assertThat(entries(store)).hasSizeLessThanOrEqualTo(100);
    }
    for (int distance = 1; distance <= 89; distance++) {
      assertThat(store.get(idAt(distance))).as("distance %s", distance).isNotNull();
    }
    assertThat(store.get(idAt(1000))).isNull();
  }

  @Test
  void theBytesStayBelowTheLimit() throws Exception {
    long limit = 100 * cost(1000);
    KadStoreManager store = new KadStoreManager(serverContext, limit, Integer.MAX_VALUE);
    for (int i = 1; i <= 500; i++) {
      store.put(record(i, 0, 1000));
      assertThat((long) field(store, "storedBytes"))
          .isLessThanOrEqualTo(limit)
          .isEqualTo(entries(store).size() * cost(1000));
    }
    assertThat((int) field(store, "size")).isEqualTo(entries(store).size() * 1000);
  }

  @Test
  void expiredEntriesGoFirstThenTheFarthest() throws Exception {
    KadStoreManager store = new KadStoreManager(serverContext, NO_LIMIT, 10);
    store.put(record(1000, 0, 16)); // runs the periodic sweep, which then pauses
    for (int i = 1; i <= 9; i++) {
      KadContent stale = record(i, 0, 16);
      store.put(stale);
      if (i <= 3) {
        stale.setTimestamp(System.currentTimeMillis() - 15 * ONE_DAY_MS);
      }
    }

    store.put(record(500, 0, 16));

    // three expired ones gone, which is enough to reach nine: the far ones stay
    assertThat(entries(store)).hasSize(8).containsKeys(idAt(4), idAt(9), idAt(500), idAt(1000));

    store.put(record(20, 0, 16));
    store.put(record(21, 0, 16));
    store.put(record(22, 0, 16));
    assertThat(entries(store))
        .hasSize(9)
        .containsKey(idAt(22))
        .doesNotContainKeys(idAt(500), idAt(1000));
  }

  @Test
  void replacingARecordDoesNotCountItTwice() throws Exception {
    KadStoreManager store = new KadStoreManager(serverContext, 10 * cost(1000), 10);
    store.put(record(1, 2000, 1000));
    store.put(record(1, 1000, 500));

    assertThat(entries(store)).hasSize(1);
    assertThat((long) field(store, "storedBytes")).isEqualTo(cost(500));
    assertThat((int) field(store, "size")).isEqualTo(500);
  }

  @Test
  void everyWayOfRemovingAnEntryKeepsTheCounters() throws Exception {
    KadStoreManager store = new KadStoreManager(serverContext);
    KadContent viaGet = record(1, 0, 16);
    KadContent viaMaintain = record(2, 0, 16);
    store.put(viaGet);
    store.put(viaMaintain);

    viaGet.setTimestamp(System.currentTimeMillis() - 15 * ONE_DAY_MS);
    assertThat(store.get(idAt(1))).isNull();
    assertThat((long) field(store, "storedBytes")).isEqualTo(cost(16));

    viaMaintain.setTimestamp(System.currentTimeMillis() - 15 * ONE_DAY_MS);
    store.maintain();
    assertThat((long) field(store, "storedBytes")).isZero();
    assertThat((int) field(store, "size")).isZero();
  }

  /** The caller passes a record on only after a successful put, so a full store must not say no. */
  @Test
  void puttingTheFarthestRecordIntoAFullStoreSucceeds() throws Exception {
    KadStoreManager store = new KadStoreManager(serverContext, NO_LIMIT, 10);
    for (int i = 1; i <= 10; i++) {
      store.put(record(i, 0, 16));
    }

    assertThat(store.put(record(5000, 0, 16))).isTrue();

    assertThat(store.get(idAt(5000))).isNull();
    assertThat(entries(store)).hasSize(9);
  }
}
