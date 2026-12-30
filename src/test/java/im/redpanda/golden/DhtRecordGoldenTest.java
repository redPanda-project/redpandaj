package im.redpanda.golden;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.ByteString;
import im.redpanda.core.Command;
import im.redpanda.core.ServerContext;
import im.redpanda.dht.ChannelDht;
import im.redpanda.dht.KadContent;
import im.redpanda.dht.KademliaCommandHandler;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.NodeId;
import im.redpanda.mailbox.OhDht;
import im.redpanda.mailbox.OhId;
import im.redpanda.mailbox.OutboundHandleStore.HandleRecord;
import im.redpanda.outbound.v1.OhNodeRecord;
import im.redpanda.proto.JobAck;
import im.redpanda.proto.KademliaStore;
import im.redpanda.transport.Peer;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * Golden bytes of the signed DHT records: the generic {@code KadContent} (the node-info record is
 * exactly this, signed with the node identity), the channel-rendezvous record ({@code ChannelDht})
 * and the OH announce record ({@code OhDht}).
 *
 * <p>Signed bytes of every record: {@code Ed25519(SHA-256([8 timestamp BE][content]))} — the
 * signature covers the 32-byte hash, the public key is not part of it. DHT key: first 20 bytes of
 * {@code SHA-256("dd.MM.yy" (UTC day of the timestamp) || 64-byte public export)}.
 *
 * <p>Production API used: {@code new KadContent(long, byte[], byte[])}, {@code new KadContent(long,
 * byte[], byte[], byte[])}, {@code signWith(NodeId)}, {@code verify()}, {@code getSignature /
 * getContent / getPubkey / getTimestamp / getId}, {@code KadContent.createKademliaId(long,
 * byte[])}, {@code ChannelDht.deriveRecordNodeId / rendezvousKademliaId / buildRecordContent /
 * validateRecord / isValidRecord / extractNewest}, {@code OhDht.deriveAnnounceNodeId /
 * announceKademliaId / buildAnnounceContent / extractValidRecord}, {@code new
 * KademliaCommandHandler(ServerContext).handleKademliaStore(Peer, byte[])}, the protobuf messages
 * {@code KademliaStore}, {@code JobAck}, {@code OhNodeRecord}.
 */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class DhtRecordGoldenTest {

  @RegisterExtension static final GoldenFile GOLDEN = GoldenFile.open("dht-record");

  /** 2026-07-15T12:34:56.789Z. */
  private static final long TIMESTAMP = 1784118896789L;

  private static final long HOUR = 3_600_000L;

  private static final byte[] NODE_INFO_JSON =
      "{\"entryPoints\":[],\"uptime\":97,\"services\":[\"outbound_v1\"]}"
          .getBytes(StandardCharsets.UTF_8);

  private static final byte[] CHANNEL_SECRET = Fixtures.counting(0xC0, 32);
  private static final byte[] OH_ID = Fixtures.counting(0xD0, 20);

  /** An announce record needs the id derived from the owner's key. */
  private static final String OWNER = "mailbox-owner";

  private static final byte[] OWNED_OH_ID =
      Arrays.copyOf(
          Reference.sha256(Fixtures.ascii("redpanda.oh.v1"), Fixtures.verifyKey(OWNER)), 20);

  private static final long OWNER_EXPIRES = TIMESTAMP + 7 * 24 * HOUR;

  private static Locale localeBefore;
  private static Locale formatLocaleBefore;
  private static Locale displayLocaleBefore;

  /**
   * The DHT key contains the UTC day as text, and production formats it with {@code new
   * SimpleDateFormat("dd.MM.yy")}, i.e. with the JVM's default <i>format</i> locale. That locale
   * decides the calendar and the digits: under {@code th-TH-u-ca-buddhist} the year of 2026 is
   * "69", under {@code ja-JP-u-ca-japanese} "08", under {@code ar-u-nu-arab} the digits are
   * Arabic-Indic — each a different key (see {@link #theDhtKeyTextDependsOnTheDefaultLocale()}).
   * The golden values are those of the Gregorian calendar with ASCII digits, which is what every
   * deployed node runs with. So that they do not depend on the machine that runs the tests, the
   * whole class runs under {@link Locale#ROOT} and restores the defaults afterwards (Surefire runs
   * the classes of one fork one after the other, nothing else sees the change).
   */
  @BeforeAll
  static void pinTheDefaultLocale() {
    localeBefore = Locale.getDefault();
    formatLocaleBefore = Locale.getDefault(Locale.Category.FORMAT);
    displayLocaleBefore = Locale.getDefault(Locale.Category.DISPLAY);
    Locale.setDefault(Locale.ROOT);
  }

  @AfterAll
  static void restoreTheDefaultLocale() {
    Locale.setDefault(localeBefore);
    Locale.setDefault(Locale.Category.FORMAT, formatLocaleBefore);
    Locale.setDefault(Locale.Category.DISPLAY, displayLocaleBefore);
  }

  private static byte[] signedHash(long timestamp, byte[] content) {
    return Reference.sha256(ByteBuffer.allocate(8).putLong(timestamp).array(), content);
  }

  private static byte[] dhtKey(String utcDay, byte[] publicExport) {
    return Arrays.copyOf(
        Reference.sha256(utcDay.getBytes(StandardCharsets.UTF_8), publicExport), 20);
  }

  private static byte[] seedFor(String domainTag, byte[] secret) {
    return Reference.sha256(domainTag.getBytes(StandardCharsets.UTF_8), secret);
  }

  private static byte[] publicExportOfSeed(byte[] seed) {
    return Reference.concat(
        Reference.ed25519Public(seed), Reference.x25519Public(Reference.sha256(seed)));
  }

  // ---------------------------------------------------------------------------------------------
  // KadContent (node-info record)
  // ---------------------------------------------------------------------------------------------

  @Test
  @Order(1)
  void aNodeInfoRecordIsSignedOverTheHashOfTimestampAndContent() {
    NodeId alice = Fixtures.identity("alice");
    KadContent record = new KadContent(TIMESTAMP, alice.exportPublic(), NODE_INFO_JSON);

    record.signWith(alice);

    GOLDEN.bytes("node-info.signature", record.getSignature());
    GOLDEN.bytes("node-info.dht-key", record.getId().getBytes());
    assertThat(record.getSignature())
        .isEqualTo(
            Reference.ed25519Sign(Fixtures.seed("alice"), signedHash(TIMESTAMP, NODE_INFO_JSON)));
    assertThat(record.getId().getBytes())
        .isEqualTo(dhtKey("15.07.26", Fixtures.publicExport("alice")));
    assertThat(record.verify()).isTrue();
  }

  @Test
  @Order(2)
  void theDhtKeyRotatesWithTheUtcDay() {
    byte[] publicExport = Fixtures.publicExport("alice");
    long lastMillisecondOfTheDay = 1784159999999L; // 2026-07-15T23:59:59.999Z
    assertThat(KadContent.createKademliaId(lastMillisecondOfTheDay, publicExport).getBytes())
        .isEqualTo(dhtKey("15.07.26", publicExport));
    assertThat(KadContent.createKademliaId(lastMillisecondOfTheDay + 1, publicExport).getBytes())
        .isEqualTo(dhtKey("16.07.26", publicExport));
    GOLDEN.bytes(
        "node-info.dht-key.next-day",
        KadContent.createKademliaId(lastMillisecondOfTheDay + 1, publicExport).getBytes());
  }

  /**
   * Why {@link #pinTheDefaultLocale()} exists: the same instant and key give another DHT key under
   * a default locale with another calendar. Pinned as today's behaviour, not as desired — see TD.
   */
  @Test
  @Order(2)
  void theDhtKeyTextDependsOnTheDefaultLocale() {
    byte[] publicExport = Fixtures.publicExport("alice");
    Locale before = Locale.getDefault(Locale.Category.FORMAT);
    try {
      Locale.setDefault(Locale.Category.FORMAT, Locale.forLanguageTag("th-TH-u-ca-buddhist"));
      assertThat(KadContent.createKademliaId(TIMESTAMP, publicExport).getBytes())
          .isEqualTo(dhtKey("15.07.69", publicExport));
      for (String tag : new String[] {"en-US", "de-DE", "fr-FR", "ja-JP", "zh-CN", "ru-RU"}) {
        Locale.setDefault(Locale.Category.FORMAT, Locale.forLanguageTag(tag));
        assertThat(KadContent.createKademliaId(TIMESTAMP, publicExport).getBytes())
            .as(tag)
            .isEqualTo(dhtKey("15.07.26", publicExport));
      }
    } finally {
      Locale.setDefault(Locale.Category.FORMAT, before);
    }
  }

  @Test
  @Order(3)
  void aCheckedInNodeInfoSignatureVerifiesAndTamperedRecordsDoNot() {
    byte[] signature = GOLDEN.input("node-info.signature");
    byte[] publicExport = Fixtures.publicExport("alice");

    assertThat(new KadContent(TIMESTAMP, publicExport, NODE_INFO_JSON, signature).verify())
        .isTrue();

    byte[] otherContent = NODE_INFO_JSON.clone();
    otherContent[5] ^= 0x01;
    byte[] otherSignature = signature.clone();
    otherSignature[10] ^= 0x01;
    assertThat(new KadContent(TIMESTAMP, publicExport, otherContent, signature).verify()).isFalse();
    assertThat(new KadContent(TIMESTAMP + 1, publicExport, NODE_INFO_JSON, signature).verify())
        .isFalse();
    assertThat(new KadContent(TIMESTAMP, publicExport, NODE_INFO_JSON, otherSignature).verify())
        .isFalse();
    assertThat(
            new KadContent(TIMESTAMP, Fixtures.publicExport("bob"), NODE_INFO_JSON, signature)
                .verify())
        .isFalse();
    assertThat(
            new KadContent(TIMESTAMP, Arrays.copyOf(publicExport, 63), NODE_INFO_JSON, signature)
                .verify())
        .isFalse();
    assertThat(
            new KadContent(TIMESTAMP, publicExport, NODE_INFO_JSON, Arrays.copyOf(signature, 63))
                .verify())
        .isFalse();
    // only the Ed25519 half of the public export is covered by the signature check —
    // pinned as today's behaviour, not as desired — see TD
    byte[] otherEncryptionKey =
        Reference.concat(Fixtures.verifyKey("alice"), Fixtures.x25519Public("bob"));
    assertThat(new KadContent(TIMESTAMP, otherEncryptionKey, NODE_INFO_JSON, signature).verify())
        .isTrue();
    // verify() on unsigned content throws instead of answering false —
    // pinned as today's behaviour, not as desired — see TD
    assertThatThrownBy(() -> new KadContent(TIMESTAMP, publicExport, NODE_INFO_JSON).verify())
        .isInstanceOf(RuntimeException.class);
  }

  /** The receive path of a DHT store: a valid record is acknowledged, a forged one is not. */
  @Test
  @Order(4)
  void theStoreHandlerAcknowledgesOnlyRecordsWithAValidSignature() throws Exception {
    byte[] signature = GOLDEN.input("node-info.signature");
    ServerContext bob = Fixtures.context("bob");
    KademliaCommandHandler handler = new KademliaCommandHandler(bob);
    Peer sender = Fixtures.client(9701);
    KademliaStore valid =
        KademliaStore.newBuilder()
            .setJobId(4711)
            .setTimestamp(TIMESTAMP)
            .setPublicKey(ByteString.copyFrom(Fixtures.publicExport("alice")))
            .setContent(ByteString.copyFrom(NODE_INFO_JSON))
            .setSignature(ByteString.copyFrom(signature))
            .build();

    handler.handleKademliaStore(
        sender, valid.toBuilder().setTimestamp(TIMESTAMP - 1).build().toByteArray());
    assertThat(Fixtures.takeWritten(sender)).as("forged record: no ack").isEmpty();

    handler.handleKademliaStore(sender, valid.toByteArray());
    assertThat(JobAck.parseFrom(Fixtures.takeFrame(sender, Command.JOB_ACK)).getJobId())
        .isEqualTo(4711);
  }

  // ---------------------------------------------------------------------------------------------
  // ChannelDht
  // ---------------------------------------------------------------------------------------------

  @Test
  @Order(5)
  void theChannelRecordIdentityAndKeyAreDerivedFromTheChannelSecret() {
    NodeId recordNodeId = ChannelDht.deriveRecordNodeId(CHANNEL_SECRET);
    KademliaId key = ChannelDht.rendezvousKademliaId(CHANNEL_SECRET, TIMESTAMP);

    GOLDEN.bytes("channel.record-identity.private-export", recordNodeId.exportWithPrivate());
    GOLDEN.bytes("channel.dht-key", key.getBytes());
    byte[] seed = seedFor("redpanda.channel.rendezvous.v1", CHANNEL_SECRET);
    assertThat(Arrays.copyOf(recordNodeId.exportWithPrivate(), 32)).isEqualTo(seed);
    assertThat(recordNodeId.exportPublic()).isEqualTo(publicExportOfSeed(seed));
    assertThat(key.getBytes()).isEqualTo(dhtKey("15.07.26", publicExportOfSeed(seed)));
  }

  @Test
  @Order(6)
  void theChannelRecordIsSignedWithTheDerivedIdentity() {
    byte[] content = Fixtures.counting(3, ChannelDht.RECORD_SIZE_BYTES);

    KadContent record = ChannelDht.buildRecordContent(CHANNEL_SECRET, content, TIMESTAMP);

    GOLDEN.bytes("channel.record.signature", record.getSignature());
    byte[] seed = seedFor("redpanda.channel.rendezvous.v1", CHANNEL_SECRET);
    assertThat(record.getTimestamp()).isEqualTo(TIMESTAMP);
    assertThat(record.getContent()).isEqualTo(content);
    assertThat(record.getPubkey()).isEqualTo(publicExportOfSeed(seed));
    assertThat(record.getSignature())
        .isEqualTo(Reference.ed25519Sign(seed, signedHash(TIMESTAMP, content)));
    assertThat(record.getId())
        .isEqualTo(ChannelDht.rendezvousKademliaId(CHANNEL_SECRET, TIMESTAMP));
    assertThatThrownBy(
            () -> ChannelDht.buildRecordContent(CHANNEL_SECRET, new byte[1023], TIMESTAMP))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  @Order(7)
  void aCheckedInChannelRecordValidatesAndEveryDefectIsNamed() {
    byte[] signature = GOLDEN.input("channel.record.signature");
    byte[] content = Fixtures.counting(3, ChannelDht.RECORD_SIZE_BYTES);
    byte[] publicExport =
        publicExportOfSeed(seedFor("redpanda.channel.rendezvous.v1", CHANNEL_SECRET));
    KadContent record = new KadContent(TIMESTAMP, publicExport, content, signature);

    assertThat(ChannelDht.validateRecord(record, TIMESTAMP))
        .isEqualTo(ChannelDht.RecordValidation.VALID);
    assertThat(ChannelDht.isValidRecord(record, TIMESTAMP + 50 * HOUR)).isTrue();
    assertThat(ChannelDht.validateRecord(record, TIMESTAMP + 50 * HOUR + 1))
        .isEqualTo(ChannelDht.RecordValidation.EXPIRED);
    assertThat(ChannelDht.validateRecord(record, TIMESTAMP - HOUR / 4))
        .isEqualTo(ChannelDht.RecordValidation.VALID);
    assertThat(ChannelDht.validateRecord(record, TIMESTAMP - HOUR / 4 - 1))
        .isEqualTo(ChannelDht.RecordValidation.FUTURE_DATED);

    byte[] tamperedContent = content.clone();
    tamperedContent[1023] ^= 0x01;
    byte[] tamperedSignature = signature.clone();
    tamperedSignature[63] ^= 0x01;
    assertThat(
            ChannelDht.validateRecord(
                new KadContent(TIMESTAMP, publicExport, tamperedContent, signature), TIMESTAMP))
        .isEqualTo(ChannelDht.RecordValidation.BAD_SIGNATURE);
    assertThat(
            ChannelDht.validateRecord(
                new KadContent(TIMESTAMP, publicExport, content, tamperedSignature), TIMESTAMP))
        .isEqualTo(ChannelDht.RecordValidation.BAD_SIGNATURE);
    assertThat(
            ChannelDht.validateRecord(
                new KadContent(TIMESTAMP + 1, publicExport, content, signature), TIMESTAMP))
        .isEqualTo(ChannelDht.RecordValidation.BAD_SIGNATURE);
    assertThat(
            ChannelDht.validateRecord(
                new KadContent(TIMESTAMP, publicExport, Arrays.copyOf(content, 1023), signature),
                TIMESTAMP))
        .isEqualTo(ChannelDht.RecordValidation.WRONG_SIZE);
    assertThat(
            ChannelDht.validateRecord(
                new KadContent(TIMESTAMP, publicExport, null, signature), TIMESTAMP))
        .isEqualTo(ChannelDht.RecordValidation.MISSING_CONTENT);

    KademliaId key = ChannelDht.rendezvousKademliaId(CHANNEL_SECRET, TIMESTAMP);
    KadContent forged = new KadContent(TIMESTAMP + 5, publicExport, content, signature);
    assertThat(ChannelDht.extractNewest(List.of(forged, record), key, TIMESTAMP)).isSameAs(record);
    assertThat(ChannelDht.extractNewest(List.of(forged), key, TIMESTAMP)).isNull();
    assertThat(ChannelDht.extractNewest(List.of(record), new KademliaId(new byte[20]), TIMESTAMP))
        .isNull();
  }

  // ---------------------------------------------------------------------------------------------
  // OhDht
  // ---------------------------------------------------------------------------------------------

  @Test
  @Order(8)
  void theOhAnnounceIdentityAndKeyAreDerivedFromTheOhId() {
    NodeId announceNodeId = OhDht.deriveAnnounceNodeId(OhId.fromBytes(OH_ID));
    KademliaId key = OhDht.announceKademliaId(OhId.fromBytes(OH_ID), TIMESTAMP);

    GOLDEN.bytes("oh.announce-identity.private-export", announceNodeId.exportWithPrivate());
    GOLDEN.bytes("oh.dht-key", key.getBytes());
    byte[] seed = seedFor("redpanda.oh.announce.v1", OH_ID);
    assertThat(Arrays.copyOf(announceNodeId.exportWithPrivate(), 32)).isEqualTo(seed);
    assertThat(announceNodeId.exportPublic()).isEqualTo(publicExportOfSeed(seed));
    assertThat(key.getBytes()).isEqualTo(dhtKey("15.07.26", publicExportOfSeed(seed)));
  }

  @Test
  @Order(9)
  void theOhAnnounceRecordIsPaddedWithRandomBytesAndSigned() throws Exception {
    String randomSeed = "dht/oh-announce";
    KademliaId host = new KademliaId(Fixtures.kademliaId("carol"));

    byte[] ownerSignature =
        Reference.ed25519Sign(
            Fixtures.seed(OWNER),
            Reference.concat(
                new byte[] {0x02},
                Fixtures.ascii("redpanda.oh.owner.v1"),
                OWNED_OH_ID,
                host.getBytes(),
                ByteBuffer.allocate(8).putLong(OWNER_EXPIRES).array()));
    HandleRecord handle =
        new HandleRecord(
            Fixtures.verifyKey(OWNER),
            TIMESTAMP,
            OWNER_EXPIRES,
            ownerSignature,
            OWNER_EXPIRES,
            host.getBytes());

    KadContent record;
    long drawn;
    try (GoldenRandom.Session session = GoldenRandom.activate(randomSeed)) {
      record = OhDht.buildAnnounceContent(OhId.fromBytes(OWNED_OH_ID), host, handle, TIMESTAMP);
      drawn = session.bytesDrawn();
    }

    GOLDEN.bytes("oh.record.content", record.getContent());
    GOLDEN.bytes("oh.record.signature", record.getSignature());
    GOLDEN.number("oh.record.random-bytes-drawn", drawn);

    byte[] seed = seedFor("redpanda.oh.announce.v1", OWNED_OH_ID);
    assertThat(record.getContent()).hasSize(OhDht.RECORD_SIZE_BYTES);
    assertThat(record.getPubkey()).isEqualTo(publicExportOfSeed(seed));
    assertThat(record.getTimestamp()).isEqualTo(TIMESTAMP);
    assertThat(record.getSignature())
        .isEqualTo(Reference.ed25519Sign(seed, signedHash(TIMESTAMP, record.getContent())));
    OhNodeRecord parsed = OhNodeRecord.parseFrom(record.getContent());
    assertThat(parsed.getOhIdHash().toByteArray()).isEqualTo(Reference.sha256(OWNED_OH_ID));
    assertThat(parsed.getNodeId().toByteArray()).isEqualTo(Fixtures.kademliaId("carol"));
    assertThat(parsed.getAnnouncedAtMs()).isEqualTo(TIMESTAMP);
    assertThat(parsed.getEndpoint()).isEmpty();
    // the owner proof: the first random bytes drawn are its nonce
    byte[] nonce = GoldenRandom.streamBytes(randomSeed, 0, 12);
    byte[] proofKey = Reference.sha256(Fixtures.ascii("redpanda.oh.owner.proof.v1"), OWNED_OH_ID);
    byte[] plaintext =
        Reference.concat(
            Fixtures.verifyKey(OWNER),
            ByteBuffer.allocate(8).putLong(OWNER_EXPIRES).array(),
            ownerSignature);
    assertThat(parsed.getOwnerProof().toByteArray())
        .isEqualTo(
            Reference.concat(nonce, Reference.gcmEncrypt(proofKey, nonce, plaintext, new byte[0])));
    // the padding is the tail of the random bytes drawn (earlier draws are discarded attempts)
    byte[] padding = parsed.getPadding().toByteArray();
    assertThat(padding)
        .isEqualTo(GoldenRandom.streamBytes(randomSeed, drawn - padding.length, padding.length));
  }

  @Test
  @Order(10)
  void aCheckedInOhAnnounceRecordResolvesAndTamperedOnesDoNot() {
    byte[] content = GOLDEN.input("oh.record.content");
    byte[] signature = GOLDEN.input("oh.record.signature");
    OhId ohId = OhId.fromBytes(OWNED_OH_ID);
    byte[] publicExport = publicExportOfSeed(seedFor("redpanda.oh.announce.v1", OWNED_OH_ID));
    KadContent record = new KadContent(TIMESTAMP, publicExport, content, signature);

    OhNodeRecord resolved = OhDht.extractValidRecord(List.of(record), ohId, TIMESTAMP + HOUR);
    assertThat(resolved).isNotNull();
    assertThat(resolved.getNodeId().toByteArray()).isEqualTo(Fixtures.kademliaId("carol"));
    assertThat(OhDht.extractValidRecord(List.of(record), ohId, TIMESTAMP + 26 * HOUR)).isNotNull();
    assertThat(OhDht.extractValidRecord(List.of(record), ohId, TIMESTAMP + 26 * HOUR + 1)).isNull();

    byte[] tamperedContent = content.clone();
    tamperedContent[40] ^= 0x01;
    byte[] tamperedSignature = signature.clone();
    tamperedSignature[0] ^= 0x01;
    assertThat(
            OhDht.extractValidRecord(
                List.of(new KadContent(TIMESTAMP, publicExport, tamperedContent, signature)),
                ohId,
                TIMESTAMP))
        .isNull();
    assertThat(
            OhDht.extractValidRecord(
                List.of(new KadContent(TIMESTAMP, publicExport, content, tamperedSignature)),
                ohId,
                TIMESTAMP))
        .isNull();
    assertThat(
            OhDht.extractValidRecord(
                List.of(new KadContent(TIMESTAMP + 1, publicExport, content, signature)),
                ohId,
                TIMESTAMP))
        .isNull();
    // a correctly signed record of another identity (alice signs the same content)
    KadContent foreign = new KadContent(TIMESTAMP, Fixtures.publicExport("alice"), content);
    foreign.signWith(Fixtures.identity("alice"));
    assertThat(foreign.verify()).isTrue();
    assertThat(OhDht.extractValidRecord(List.of(foreign), ohId, TIMESTAMP)).isNull();
    // the record of one OH does not resolve another OH
    assertThat(
            OhDht.extractValidRecord(
                List.of(record), OhId.fromBytes(Fixtures.counting(0xD1, 20)), TIMESTAMP))
        .isNull();
  }
}
