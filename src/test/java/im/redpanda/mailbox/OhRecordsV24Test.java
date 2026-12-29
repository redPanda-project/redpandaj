package im.redpanda.mailbox;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import im.redpanda.core.ServerContext;
import im.redpanda.crypto.suite.DhtRecordLimits;
import im.redpanda.dht.DhtRecordV24;
import im.redpanda.dht.StoredRecord;
import im.redpanda.dht.TestRecords;
import im.redpanda.identity.KademliaId;
import im.redpanda.outbound.v1.OhNodeRecord;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/** The mailbox announcement and the pairs of lookups on protocol 24. */
class OhRecordsV24Test {

  private static final long DAY = Duration.ofDays(1).toMillis();

  private final OhId ohId = OhId.fromBytes(new KademliaId().getBytes());
  private final KademliaId host = new KademliaId();
  private final long now = System.currentTimeMillis();

  private static ServerContext node() {
    ServerContext node = ServerContext.buildDefaultServerContext();
    node.setProtocol24(true);
    node.setSuiteRegistry(TestRecords.SUITES);
    return node;
  }

  private DhtRecordV24 announcement(long at) {
    return OhDht.buildAnnounceRecord(TestRecords.SUITES, ohId, host, at);
  }

  @Test
  void anAnnouncementHeldHereIsResolved() {
    ServerContext node = node();
    assertThat(node.getKadStoreManager().put(announcement(now))).isTrue();
    List<KademliaId> resolved = new ArrayList<>();

    OhResolveJob.resolve(
        node,
        ohId,
        record -> resolved.add(new KademliaId(record.getNodeId().toByteArray())),
        () -> {});

    assertThat(resolved).containsExactly(host);
  }

  @Test
  void locationAndSignerChangeWithTheDay() {
    StoredRecord.Key today = OhDht.announceKey(TestRecords.SUITES, ohId, now);
    StoredRecord.Key tomorrow = OhDht.announceKey(TestRecords.SUITES, ohId, now + DAY);

    assertThat(announcement(now).key()).isEqualTo(today);
    assertThat(tomorrow.location()).isNotEqualTo(today.location());
    assertThat(tomorrow.signerId()).isNotEqualTo(today.signerId());
  }

  @Test
  void onlyACurrentAnnouncementOfThisMailboxIsRead() throws InvalidProtocolBufferException {
    DhtRecordV24 record = announcement(now);
    // the same announcement, padded to the length of a channel record
    OhNodeRecord.Builder content = OhNodeRecord.parseFrom(record.getContent()).toBuilder();
    int length = DhtRecordLimits.STANDARD.channelRecordBytes();
    content.clearPadding();
    content.setPadding(
        ByteString.copyFrom(new byte[length - content.build().getSerializedSize() - 3]));
    DhtRecordV24 channelRecord =
        DhtRecordV24.create(
            TestRecords.SUITES,
            DhtRecordV24.KIND_CHANNEL,
            ohId.toBytes(),
            content.build().toByteArray(),
            now);

    assertThat(OhDht.readRecord(record, ohId, now)).isNotNull();
    assertThat(OhDht.readRecord(record, ohId, now + OhDht.MAX_RECORD_AGE_MS + 1)).isNull();
    assertThat(OhDht.readRecord(record, OhId.fromBytes(new KademliaId().getBytes()), now)).isNull();
    assertThat(OhDht.readRecord(channelRecord, ohId, now)).isNull();
  }
}
