package im.redpanda.mailbox;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.identity.KademliaId;
import java.util.HashMap;
import java.util.Map;
import org.bouncycastle.util.encoders.Hex;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class OutboundHandleStoreTest {

  private OutboundStore outboundStore;
  private OutboundHandleStore store;
  private OhId ohId;
  private byte[] authKey;

  @BeforeEach
  void setUp() {
    outboundStore = OutboundStore.inMemory();
    store = outboundStore.handles();
    ohId = OhId.fromHex("12".repeat(OhId.GARLIC_BYTES));
    authKey = Hex.decode("ABCDEF");
  }

  private static final KademliaId HOST = new KademliaId();

  @Test
  void putAndGet() {
    long created = System.currentTimeMillis();
    long expires = created + 10000;
    OutboundHandleStore.HandleRecord handleRecord =
        new OutboundHandleStore.HandleRecord(authKey, created, expires);

    store.put(ohId, handleRecord);

    OutboundHandleStore.HandleRecord retrieved = store.get(ohId);
    assertThat(retrieved).isNotNull();
    assertThat(retrieved.getCreatedAtMs()).isEqualTo(created);
    assertThat(retrieved.getExpiresAtMs()).isEqualTo(expires);
    assertThat(retrieved.getOhAuthPublicKey()).isEqualTo(authKey);
  }

  @Test
  void remove() {
    long created = System.currentTimeMillis();
    OutboundHandleStore.HandleRecord handleRecord =
        new OutboundHandleStore.HandleRecord(authKey, created, created + 10000);
    store.put(ohId, handleRecord);
    assertThat(store.get(ohId)).isNotNull();

    // T109: a handle is only ever removed together with its mailbox
    outboundStore.removeHandle(ohId);
    assertThat(store.get(ohId)).isNull();
  }

  @Test
  void listingsCopeWithPersistedKeysThatAreNoLongerValidOhIds() {
    // T129: a pre-T129 handle may have been registered with a 16..64-byte oh_id. Such a persisted
    // key must not abort the announce listing, and the expiry sweep must still see it.
    long now = System.currentTimeMillis();
    Map<String, OutboundHandleStore.HandleRecord> handles = new HashMap<>();
    String legacyKey = "34".repeat(32);
    // only handles with an owner signature are listed, so both carry one
    OutboundHandleStore.HandleRecord signed =
        new OutboundHandleStore.HandleRecord(
            authKey, now, now + 10000, new byte[64], now + 10000, HOST.getBytes());
    handles.put(legacyKey, signed);
    handles.put(ohId.toHex(), signed);
    OutboundHandleStore legacyStore = new OutboundHandleStore(outboundStore, handles);

    assertThat(legacyStore.listActiveOhIds(now, false, HOST)).containsExactly(ohId);
    assertThat(legacyStore.expiredKeysBefore(now + 20000))
        .containsExactlyInAnyOrder(legacyKey, ohId.toHex());
  }
}
