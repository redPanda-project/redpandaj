package im.redpanda.mailbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.gson.JsonParser;
import im.redpanda.core.ServerContext;
import im.redpanda.dht.KadContent;
import im.redpanda.identity.KademliaId;
import im.redpanda.mailbox.OutboundHandleStore.HandleRecord;
import im.redpanda.testutil.MailboxOwner;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import org.junit.jupiter.api.Test;

/** The stored owner signature, and which handles are announced. */
class OwnerSignatureStorageTest {

  private final long now = System.currentTimeMillis();
  private final KademliaId nodeId = new KademliaId();

  @Test
  void aRecordWithoutOwnerSignatureKeepsItsFormat() throws Exception {
    String stored =
        "{\"ohAuthPublicKey\":\""
            + Base64.getEncoder().encodeToString(new byte[32])
            + "\",\"createdAtMs\":1,\"expiresAtMs\":2}";

    HandleRecord record = HandleRecord.fromJsonBytes(stored.getBytes(StandardCharsets.UTF_8));

    assertThat(record.getOwnerSignature()).isNull();
    assertThat(JsonParser.parseString(new String(record.toJsonBytes(), StandardCharsets.UTF_8)))
        .isEqualTo(JsonParser.parseString(stored));
  }

  @Test
  void theOwnerSignatureSurvivesStorage() throws Exception {
    HandleRecord record = MailboxOwner.create().record(nodeId, now, now + 60_000);

    HandleRecord read = HandleRecord.fromJsonBytes(record.toJsonBytes());

    assertThat(read.getOwnerSignature()).isEqualTo(record.getOwnerSignature());
    assertThat(read.getOwnerSignatureExpiresAtMs()).isEqualTo(now + 60_000);
    assertThat(read.isSignedFor(nodeId)).isTrue();
    assertThat(read.isSignedFor(new KademliaId())).isFalse();
  }

  @Test
  void anOwnerSignatureWithoutItsExpiryIsRejected() {
    String stored =
        "{\"ohAuthPublicKey\":\"AAAA\",\"createdAtMs\":1,\"expiresAtMs\":2,"
            + "\"ownerSignature\":\"AAAA\"}";

    assertThatThrownBy(() -> HandleRecord.fromJsonBytes(stored.getBytes(StandardCharsets.UTF_8)))
        .isInstanceOf(IOException.class);
  }

  @Test
  void onlyHandlesWithARunningOwnerSignatureAreListedForAnnouncing() {
    OutboundHandleStore handles = OutboundStore.inMemory().handles();
    MailboxOwner signed = MailboxOwner.create();
    MailboxOwner unsigned = MailboxOwner.create();
    MailboxOwner lapsed = MailboxOwner.create();
    handles.put(signed.ohId(), signed.record(nodeId, now, now + 60_000));
    handles.put(unsigned.ohId(), new HandleRecord(unsigned.publicKey(), now, now + 60_000));
    handles.put(
        lapsed.ohId(),
        new HandleRecord(
            lapsed.publicKey(),
            now,
            now + 60_000,
            lapsed.ownerSignature(nodeId, now - 1),
            now - 1,
            nodeId.getBytes()));

    MailboxOwner elsewhere = MailboxOwner.create();
    handles.put(elsewhere.ohId(), elsewhere.record(new KademliaId(), now, now + 60_000));
    // the signature runs, the lease of the mailbox does not
    MailboxOwner ended = MailboxOwner.create();
    handles.put(
        ended.ohId(),
        new HandleRecord(
            ended.publicKey(),
            now - 2,
            now - 1,
            ended.ownerSignature(nodeId, now + 60_000),
            now + 60_000,
            nodeId.getBytes()));

    assertThat(handles.listActiveOhIds(now, false, nodeId)).isEqualTo(List.of(signed.ohId()));
  }

  @Test
  void theAnnounceJobPublishesARecordThatResolves() throws Exception {
    ServerContext context = ServerContext.buildDefaultServerContext();
    OutboundStore store = OutboundStore.inMemory();
    context.setOutboundStore(store);
    MailboxOwner signed = MailboxOwner.create();
    MailboxOwner unsigned = MailboxOwner.create();
    store.handles().put(signed.ohId(), signed.record(context.getOwnNodeId(), now, now + 60_000));
    store.handles().put(unsigned.ohId(), new HandleRecord(unsigned.publicKey(), now, now + 60_000));

    MailboxOwner lapsed = MailboxOwner.create();
    store
        .handles()
        .put(lapsed.ohId(), lapsed.record(context.getOwnNodeId(), now - 120_000, now - 1));
    MailboxOwner elsewhere = MailboxOwner.create();
    store.handles().put(elsewhere.ohId(), elsewhere.record(new KademliaId(), now, now + 60_000));
    // a running lease with a lapsed signature
    MailboxOwner stale = MailboxOwner.create();
    store
        .handles()
        .put(
            stale.ohId(),
            new HandleRecord(
                stale.publicKey(),
                now,
                now + 60_000,
                stale.ownerSignature(context.getOwnNodeId(), now - 1),
                now - 1,
                context.getOwnNodeId().getBytes()));

    new OhAnnounceJob.SingleAnnounceJob(context, unsigned.ohId(), 1, 1).start();
    new OhAnnounceJob.SingleAnnounceJob(context, lapsed.ohId(), 1, 1).start();
    new OhAnnounceJob.SingleAnnounceJob(context, elsewhere.ohId(), 1, 1).start();
    new OhAnnounceJob.SingleAnnounceJob(context, stale.ohId(), 1, 1).start();
    new OhAnnounceJob.SingleAnnounceJob(context, signed.ohId(), 1, 1).start();

    KadContent published = null;
    for (int i = 0; i < 500 && published == null; i++) {
      Thread.sleep(10);
      published =
          context
              .getKadStoreManager()
              .get(OhDht.announceKademliaId(signed.ohId(), System.currentTimeMillis()));
    }
    assertThat(published).isNotNull();
    assertThat(
            OhDht.extractValidRecord(List.of(published), signed.ohId(), System.currentTimeMillis()))
        .isNotNull();
    // the signed job may have run before the others
    Thread.sleep(200);
    for (MailboxOwner skipped : List.of(unsigned, lapsed, elsewhere, stale)) {
      assertThat(
              context
                  .getKadStoreManager()
                  .get(OhDht.announceKademliaId(skipped.ohId(), System.currentTimeMillis())))
          .isNull();
    }
  }
}
