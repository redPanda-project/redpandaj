package im.redpanda.dht;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.ServerContext;
import im.redpanda.identity.KademliaId;
import java.lang.reflect.Field;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Regression tests for the {@code KadStoreManager} retention rules (L6 / bug hunt 2026-07-26 and
 * the T67 follow-up):
 *
 * <ul>
 *   <li>expiry at {@code MAX_KEEP_TIME} (14 days) is enforced regardless of store size — by the
 *       periodic sweep in {@code put()} and lazily in {@code get()} — so a node never serves a
 *       record that {@code put()} would reject as too old,
 *   <li>the shorter, distance-based {@code keepTime} only applies above the 10 MB {@code MIN_SIZE}
 *       gate (space pressure); below it, dropping the gate would collapse retention to the
 *       61-minute floor for typical entries (XOR distance ~160) and wipe small stores.
 * </ul>
 */
class KadStoreManagerMinSizeTest {

  private static final long ONE_DAY_MS = 1000L * 60L * 60L * 24L;

  private ServerContext serverContext;
  private KadStoreManager kadStoreManager;

  @BeforeEach
  void setUp() throws Exception {
    serverContext = ServerContext.buildDefaultServerContext();
    kadStoreManager = new KadStoreManager(serverContext);
    resetStore();
  }

  @AfterEach
  void tearDown() throws Exception {
    resetStore();
  }

  /**
   * Even below MIN_SIZE the sweep must drop entries older than MAX_KEEP_TIME: the map itself no
   * longer contains the entry after a put (not just filtered by get()).
   */
  @Test
  void put_evictsEntriesOlderThanMaxKeepTimeEvenBelowMinSize() throws Exception {
    KadContent ancient = storeDirectly(100L * ONE_DAY_MS, null);

    assertThat(kadStoreManager.put(freshContent())).isTrue();

    assertThat(rawEntries().containsKey(ancient.key())).isFalse();
  }

  /**
   * Below MIN_SIZE the distance-based shortening must NOT apply: a 2-day-old entry at the maximum
   * XOR distance (keepTime would be the 61-minute floor under space pressure) survives the sweep.
   */
  @Test
  void put_doesNotApplyDistanceBasedKeepTimeBelowMinSize() throws Exception {
    KadContent recent = storeDirectly(2L * ONE_DAY_MS, idAtMaxDistanceFromUs());

    assertThat(kadStoreManager.put(freshContent())).isTrue();

    assertThat(kadStoreManager.get(recent.getId())).isNotNull();
  }

  /** Above MIN_SIZE the same 2-day-old, maximum-distance entry is evicted (keepTime 61 min). */
  @Test
  void put_appliesDistanceBasedKeepTimeAboveMinSize() throws Exception {
    KadContent recent = storeDirectly(2L * ONE_DAY_MS, idAtMaxDistanceFromUs());
    setField("size", 11 * 1024 * 1024);

    assertThat(kadStoreManager.put(freshContent())).isTrue();

    assertThat(kadStoreManager.get(recent.getId())).isNull();
  }

  /**
   * Space pressure must be measured after the hard-expiry pass: if the store exceeds MIN_SIZE only
   * because of stale (&gt;MAX_KEEP_TIME) bulk, the distance-based shortening must not fire and a
   * 2-day-old, maximum-distance entry survives the sweep.
   */
  @Test
  void put_ignoresStaleBulkWhenDecidingSpacePressure() throws Exception {
    storeDirectly(100L * ONE_DAY_MS, null, new byte[11 * 1024 * 1024]);
    KadContent recent = storeDirectly(2L * ONE_DAY_MS, idAtMaxDistanceFromUs());

    assertThat(kadStoreManager.put(freshContent())).isTrue();

    assertThat(kadStoreManager.get(recent.getId())).isNotNull();
  }

  /**
   * maintain() may be the only regularly running entry point on a node that receives no puts and no
   * gets: it must expire stale entries (map and size bookkeeping) instead of retaining them
   * forever.
   */
  @Test
  void maintain_expiresStaleEntriesInsteadOfRespreadingThem() throws Exception {
    storeDirectly(100L * ONE_DAY_MS, null);

    kadStoreManager.maintain();

    assertThat(rawEntries()).isEmpty();
    assertThat(currentSize()).isZero();
  }

  /**
   * The sweep only runs from put(): a node receiving no puts must still never serve an entry older
   * than MAX_KEEP_TIME — get() expires it lazily and removes it from the store.
   */
  @Test
  void get_expiresEntriesOlderThanMaxKeepTime() throws Exception {
    KadContent ancient = storeDirectly(100L * ONE_DAY_MS, null);

    assertThat(kadStoreManager.get(ancient.getId())).isNull();
    assertThat(rawEntries().containsKey(ancient.key())).isFalse();
  }

  private KadContent freshContent() {
    return new KadContent(System.currentTimeMillis(), randomKey(), new byte[16]);
  }

  /**
   * An id whose most significant bit differs from our node id: XOR distance 160, the worst case for
   * the distance-based keepTime (clamped to the 61-minute floor).
   */
  private KademliaId idAtMaxDistanceFromUs() {
    byte[] bytes = serverContext.getOwnNodeId().getBytes().clone();
    bytes[0] ^= (byte) 0x80;
    return new KademliaId(bytes);
  }

  private KadContent storeDirectly(long ageMillis, KademliaId forcedId) throws Exception {
    return storeDirectly(ageMillis, forcedId, new byte[16]);
  }

  /**
   * Puts an entry straight into the backing map: {@code put()} itself rejects anything older than
   * MAX_KEEP_TIME. An optional forced id allows a deterministic XOR distance to our node id.
   */
  private KadContent storeDirectly(long ageMillis, KademliaId forcedId, byte[] payload)
      throws Exception {
    KadContent content =
        new KadContent(System.currentTimeMillis() - ageMillis, randomKey(), payload);
    if (forcedId != null) {
      content.setId(forcedId);
    }

    rawEntries().put(content.key(), content);
    setField("size", currentSize() + payload.length);

    return content;
  }

  private int currentSize() throws Exception {
    Field field = KadStoreManager.class.getDeclaredField("size");
    field.setAccessible(true);
    return (int) field.get(kadStoreManager);
  }

  private static byte[] randomKey() {
    return new im.redpanda.identity.NodeId().exportPublic();
  }

  @SuppressWarnings("unchecked")
  private Map<StoredRecord.Key, StoredRecord> rawEntries() throws Exception {
    Field entriesField = KadStoreManager.class.getDeclaredField("entries");
    entriesField.setAccessible(true);
    return (Map<StoredRecord.Key, StoredRecord>) entriesField.get(kadStoreManager);
  }

  /**
   * Since T118 the store is instance state, so every test already starts on an empty manager; the
   * reset is kept so a test that stores through {@code put()} cannot leak into the next one.
   */
  private void resetStore() throws Exception {
    rawEntries().clear();

    setField("size", 0);
    setField("lastCleanup", 0L);
  }

  private void setField(String name, Object value) throws Exception {
    Field field = KadStoreManager.class.getDeclaredField(name);
    field.setAccessible(true);
    field.set(kadStoreManager, value);
  }
}
