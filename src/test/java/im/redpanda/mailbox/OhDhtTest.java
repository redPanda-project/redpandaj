package im.redpanda.mailbox;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.ByteString;
import im.redpanda.dht.KadContent;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.NodeId;
import im.redpanda.identity.crypt.Sha256Hash;
import im.redpanda.outbound.v1.OhNodeRecord;
import im.redpanda.testutil.MailboxOwner;
import java.security.SecureRandom;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * MS02b: tests for the OH → host-node DHT discovery primitives — deterministic announce-key
 * derivation, fixed-size (padded) records, and validation of resolve results.
 */
class OhDhtTest {

  private static final SecureRandom RANDOM = new SecureRandom();

  private static OhId randomOhId() {
    return MailboxOwner.create().ohId();
  }

  private static KademliaId randomNodeKadId() {
    byte[] bytes = new byte[KademliaId.ID_LENGTH_BYTES];
    RANDOM.nextBytes(bytes);
    return new KademliaId(bytes);
  }

  // --- Announce key derivation ---

  @Test
  void deriveAnnounceNodeId_isDeterministic() {
    OhId ohId = randomOhId();

    NodeId first = OhDht.deriveAnnounceNodeId(ohId);
    NodeId second = OhDht.deriveAnnounceNodeId(ohId);

    assertThat(first.exportPublic()).isEqualTo(second.exportPublic());
    assertThat(first.getKademliaId()).isEqualTo(second.getKademliaId());
  }

  @Test
  void deriveAnnounceNodeId_differsPerOhId() {
    NodeId first = OhDht.deriveAnnounceNodeId(randomOhId());
    NodeId second = OhDht.deriveAnnounceNodeId(randomOhId());

    assertThat(first.exportPublic()).isNotEqualTo(second.exportPublic());
  }

  @Test
  void deriveAnnounceNodeId_exportsWireCompatiblePublicKeyAndSigns() {
    NodeId announceId = OhDht.deriveAnnounceNodeId(randomOhId());

    // Same public key length as regular NodeIds → fits all existing wire formats
    byte[] publicKey = announceId.exportPublic();
    assertThat(publicKey).hasSize(NodeId.PUBLIC_KEYLEN);

    // Sign with the derived private key, verify against the re-imported public key
    byte[] message = "announce-test".getBytes();
    byte[] signature = announceId.sign(message);
    NodeId imported = NodeId.importPublic(publicKey);
    assertThat(imported.verify(message, signature)).isTrue();
  }

  @Test
  void announceKademliaId_sameForEveryoneKnowingOhId() {
    OhId ohId = randomOhId();
    long timestamp = System.currentTimeMillis();

    assertThat(OhDht.announceKademliaId(ohId, timestamp))
        .isEqualTo(OhDht.announceKademliaId(OhId.fromBytes(ohId.toBytes()), timestamp));
  }

  // --- Announce record building (padding) ---

  @Test
  void buildAnnounceContent_recordsHaveConstantSize() {
    long now = System.currentTimeMillis();
    int expectedSize = OhDht.RECORD_SIZE_BYTES;

    for (int i = 0; i < 20; i++) {
      KadContent content = MailboxOwner.of(randomOhId()).announcement(randomNodeKadId(), now);
      assertThat(content.getContent())
          .as("every announce record must be padded to the same size")
          .hasSize(expectedSize);
    }
  }

  @Test
  void buildAnnounceContent_isSignedAndStoredUnderDerivedKey() {
    OhId ohId = randomOhId();
    KademliaId hostNode = randomNodeKadId();
    long now = System.currentTimeMillis();

    KadContent content = MailboxOwner.of(ohId).announcement(hostNode, now);

    assertThat(content.verify()).isTrue();
    assertThat(content.getId()).isEqualTo(OhDht.announceKademliaId(ohId, now));
    assertThat(content.getPubkey()).isEqualTo(OhDht.deriveAnnounceNodeId(ohId).exportPublic());
  }

  // --- Resolve-result validation ---

  @Test
  void extractValidRecord_returnsRecordWithHostNode() throws Exception {
    OhId ohId = randomOhId();
    KademliaId hostNode = randomNodeKadId();
    long now = System.currentTimeMillis();

    KadContent content = MailboxOwner.of(ohId).announcement(hostNode, now);
    OhNodeRecord record = OhDht.extractValidRecord(List.of(content), ohId, now);

    assertThat(record).isNotNull();
    assertThat(record.getNodeId().toByteArray()).isEqualTo(hostNode.getBytes());
    assertThat(record.getOhIdHash().toByteArray())
        .isEqualTo(Sha256Hash.create(ohId.toBytes()).getBytes());
  }

  @Test
  void extractValidRecord_picksNewestValidRecord() {
    OhId ohId = randomOhId();
    long now = System.currentTimeMillis();
    KademliaId oldNode = randomNodeKadId();
    KademliaId newNode = randomNodeKadId();

    KadContent older = MailboxOwner.of(ohId).announcement(oldNode, now - 10_000);
    KadContent newer = MailboxOwner.of(ohId).announcement(newNode, now);

    OhNodeRecord record = OhDht.extractValidRecord(List.of(older, newer), ohId, now);

    assertThat(record).isNotNull();
    assertThat(record.getNodeId().toByteArray())
        .as("the record with the newest timestamp wins (OH migration)")
        .isEqualTo(newNode.getBytes());
  }

  @Test
  void extractValidRecord_rejectsRecordSignedByForeignKey() {
    OhId ohId = randomOhId();
    OhId otherOhId = randomOhId();
    long now = System.currentTimeMillis();

    // Record announced for ANOTHER oh_id (signed by a different derived key)
    KadContent foreign = MailboxOwner.of(otherOhId).announcement(randomNodeKadId(), now);

    assertThat(OhDht.extractValidRecord(List.of(foreign), ohId, now)).isNull();
  }

  @Test
  void extractValidRecord_rejectsTamperedOhIdHash() throws Exception {
    OhId ohId = randomOhId();
    long now = System.currentTimeMillis();

    // a valid record whose oh_id_hash is replaced, signed with the correct derived key: a
    // mismatching hash must be rejected
    OhNodeRecord record = validRecord(ohId, now);
    byte[] content =
        record.toBuilder().setOhIdHash(ByteString.copyFrom(new byte[32])).build().toByteArray();

    assertThat(content).hasSize(OhDht.RECORD_SIZE_BYTES);
    assertThat(OhDht.extractValidRecord(List.of(signed(ohId, content, now)), ohId, now)).isNull();
  }

  @Test
  void extractValidRecord_rejectsNonPaddedRecord() throws Exception {
    OhId ohId = randomOhId();
    long now = System.currentTimeMillis();

    // a valid record without the fixed-size padding must be rejected (uniform record size is part
    // of the anti-profiling contract)
    byte[] content = validRecord(ohId, now).toBuilder().clearPadding().build().toByteArray();

    assertThat(OhDht.extractValidRecord(List.of(signed(ohId, content, now)), ohId, now)).isNull();
  }

  private static OhNodeRecord validRecord(OhId ohId, long now) throws Exception {
    KadContent content = MailboxOwner.of(ohId).announcement(randomNodeKadId(), now);
    return OhNodeRecord.parseFrom(content.getContent());
  }

  private static KadContent signed(OhId ohId, byte[] content, long now) {
    NodeId announceNodeId = OhDht.deriveAnnounceNodeId(ohId);
    KadContent kadContent = new KadContent(now, announceNodeId.exportPublic(), content);
    kadContent.signWith(announceNodeId);
    return kadContent;
  }

  @Test
  void extractValidRecord_rejectsStaleRecord() {
    OhId ohId = randomOhId();
    long now = System.currentTimeMillis();

    KadContent stale =
        MailboxOwner.of(ohId).announcement(randomNodeKadId(), now - OhDht.MAX_RECORD_AGE_MS - 1);

    assertThat(OhDht.extractValidRecord(List.of(stale), ohId, now)).isNull();
  }

  @Test
  void extractValidRecord_emptyOrNullInput_returnsNull() {
    OhId ohId = randomOhId();
    long now = System.currentTimeMillis();

    assertThat(OhDht.extractValidRecord(List.of(), ohId, now)).isNull();
    assertThat(OhDht.extractValidRecord(null, ohId, now)).isNull();
  }
}
