package im.redpanda.dht;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.UnknownFieldSet;
import im.redpanda.core.ServerContext;
import im.redpanda.crypto.identity.DirectSigner;
import im.redpanda.crypto.policy.TestPolicies;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.NodeId;
import im.redpanda.mailbox.AckPath;
import im.redpanda.mailbox.OhId;
import im.redpanda.mailbox.ReturnPathV24;
import im.redpanda.proto.DhtRecord;
import im.redpanda.proto.KademliaGet;
import im.redpanda.proto.KademliaGetAnswer;
import im.redpanda.proto.KademliaIdProto;
import im.redpanda.proto.KademliaStore;
import im.redpanda.transport.Peer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;

/** The records of protocol 24: format, store and the commands that carry them. */
class DhtRecordV24Test {

  private static final int CHANNEL = DhtRecordV24.KIND_CHANNEL;
  private static final int MAILBOX = DhtRecordV24.KIND_MAILBOX;

  private static ServerContext node24() {
    ServerContext context = ServerContext.buildDefaultServerContext();
    context.setProtocol24(true);
    context.setSuiteRegistry(TestRecords.SUITES);
    return context;
  }

  /** A channel record of the secret, told apart by its first byte. */
  private static DhtRecordV24 record(byte[] secret, long timestamp, int filler) {
    byte[] content = new byte[1024];
    content[0] = (byte) filler;
    return DhtRecordV24.create(TestRecords.SUITES, CHANNEL, secret, content, timestamp);
  }

  private static long now() {
    return System.currentTimeMillis();
  }

  @Test
  void locationAndSignerChangeAtUtcMidnight() {
    byte[] secret = TestRecords.secret();
    long midnight = Duration.ofDays(20_000).toMillis();

    assertThat(DhtRecordV24.dayOf(midnight - 1)).isEqualTo(19_999);
    assertThat(DhtRecordV24.dayOf(midnight)).isEqualTo(20_000);
    DhtRecordV24 before = record(secret, midnight - 1, 0);
    DhtRecordV24 after = record(secret, midnight, 0);

    assertThat(before.getId())
        .isEqualTo(DhtRecordV24.location(CHANNEL, secret, 19_999))
        .isNotEqualTo(after.getId());
    assertThat(before.signerId()).isNotEqualTo(after.signerId());
    assertThat(record(secret, midnight + 1, 0).signerId()).isEqualTo(after.signerId());
    assertThat(DhtRecordV24.location(MAILBOX, secret, 20_000)).isNotEqualTo(after.getId());
  }

  @Test
  void aRecordIsReadAsItWasBuilt() {
    DhtRecordV24 built = record(TestRecords.secret(), now(), 5);

    DhtRecordV24 read = DhtRecordV24.read(TestRecords.SUITES, built.toProto()).orElseThrow();

    assertThat(read.getId()).isEqualTo(built.getId());
    assertThat(read.signerId()).isEqualTo(built.signerId());
    assertThat(read.getTimestamp()).isEqualTo(built.getTimestamp());
    assertThat(read.getContent()).isEqualTo(built.getContent());
    assertThat(read.kind()).isEqualTo(CHANNEL);
  }

  @Test
  void aChangedRecordIsRejected() {
    DhtRecord good = record(TestRecords.secret(), now(), 5).toProto();
    DhtRecord other = record(TestRecords.secret(), now(), 5).toProto();
    List<UnaryOperator<DhtRecord.Builder>> changes =
        List.of(
            r -> r.setKind(MAILBOX),
            r -> r.setKind(0),
            r -> r.setKind(3),
            // the same byte, another kind
            r -> r.setKind(256 + CHANNEL),
            r -> r.setLocation(other.getLocation()),
            r -> r.setLocation(r.getLocation().substring(1)),
            r -> r.setTimestampMs(r.getTimestampMs() + 1),
            r -> r.setTimestampMs(-1),
            r -> r.clearKeys().addAllKeys(other.getKeysList()),
            r -> r.clearKeys(),
            r -> r.addKeys(other.getKeys(0)),
            r -> r.setContent(flipped(r.getContent())),
            r -> r.setSignature(other.getSignature()),
            r -> r.clearSignature());

    assertThat(DhtRecordV24.read(TestRecords.SUITES, good)).isPresent();
    for (int i = 0; i < changes.size(); i++) {
      DhtRecord changed = changes.get(i).apply(good.toBuilder()).build();
      assertThat(DhtRecordV24.read(TestRecords.SUITES, changed)).as("change %s", i).isEmpty();
    }
  }

  private static final UnknownFieldSet EXTRA =
      UnknownFieldSet.newBuilder()
          .addField(
              99,
              UnknownFieldSet.Field.newBuilder()
                  .addLengthDelimited(ByteString.copyFrom(new byte[100]))
                  .build())
          .build();

  /** The message with fields the format does not have, at the top and in the nested ones. */
  private static DhtRecord withExtras(DhtRecord record) {
    var sig = record.getSignature().getSigs(0).toBuilder().setUnknownFields(EXTRA);
    return record.toBuilder()
        .setKeys(0, record.getKeys(0).toBuilder().setUnknownFields(EXTRA))
        .setSignature(record.getSignature().toBuilder().setSigs(0, sig).setUnknownFields(EXTRA))
        .setUnknownFields(EXTRA)
        .build();
  }

  @Test
  void aRecordIsKeptInItsCanonicalForm() throws InvalidProtocolBufferException {
    ServerContext context = node24();
    DhtRecordV24 built = record(TestRecords.secret(), now(), 5);
    DhtRecord sent = withExtras(built.toProto());

    new KademliaCommandHandler(context)
        .handleKademliaStore(
            new Wire(),
            KademliaStore.newBuilder()
                .setRecord(DhtRecord.parseFrom(sent.toByteArray()))
                .build()
                .toByteArray());

    DhtRecordV24 held =
        (DhtRecordV24) context.getKadStoreManager().get(built.getId(), built.signerId());
    assertThat(held.toProto()).isEqualTo(built.toProto()).isNotEqualTo(sent);
    assertThat(held.storedSize()).isEqualTo(built.toProto().getSerializedSize());
  }

  private static ByteString flipped(ByteString bytes) {
    byte[] copy = bytes.toByteArray();
    copy[copy.length - 1] ^= 1;
    return ByteString.copyFrom(copy);
  }

  @Test
  void theContentHasExactlyTheLengthOfItsKind() {
    for (int[] wrong :
        new int[][] {
          {CHANNEL, 256},
          {CHANNEL, 1023},
          {CHANNEL, 1025},
          {MAILBOX, 1024},
          {MAILBOX, 255},
          {MAILBOX, 257},
          {3, 256}
        }) {
      assertThatThrownBy(
              () ->
                  DhtRecordV24.create(
                      TestRecords.SUITES,
                      wrong[0],
                      TestRecords.secret(),
                      new byte[wrong[1]],
                      now()))
          .isInstanceOf(IllegalArgumentException.class);
    }
    // validly signed, but too short: built by hand, as create refuses it
    for (int kind : new int[] {CHANNEL, MAILBOX}) {
      DirectSigner signer = DhtRecordV24.signer(TestRecords.SUITES, kind, new byte[32], 0);
      KademliaId location = DhtRecordV24.location(kind, new byte[32], 0);
      for (int length : new int[] {0, 255, 257, 1023, 1025}) {
        assertThat(DhtRecordV24.read(TestRecords.SUITES, signed(signer, kind, location, length)))
            .isEmpty();
      }
      assertThat(
              DhtRecordV24.read(
                  TestRecords.SUITES, signed(signer, kind, location, kind == CHANNEL ? 1024 : 256)))
          .isPresent();
    }
  }

  private static DhtRecord signed(DirectSigner signer, int kind, KademliaId location, int length) {
    byte[] tlv = signer.identity().tlv();
    byte[] message =
        java.nio.ByteBuffer.allocate(2 + tlv.length + 1 + 20 + 8 + length)
            .putShort((short) tlv.length)
            .put(tlv)
            .put((byte) kind)
            .put(location.getBytes())
            .putLong(0)
            .put(new byte[length])
            .array();
    return DhtRecord.newBuilder()
        .setKind(kind)
        .setLocation(ByteString.copyFrom(location.getBytes()))
        .addAllKeys(signer.identity().toProto())
        .setContent(ByteString.copyFrom(new byte[length]))
        .setSignature(
            im.redpanda.crypto.proto.CryptoProtoCodec.toProto(
                signer.sign("dht record".getBytes(), message)))
        .build();
  }

  @Test
  void theLimitsOfTheStoreOnProtocol23DoNotApply() throws Exception {
    KademliaId own = new KademliaId();
    ServerContext context =
        new ServerContext() {
          @Override
          public KademliaId getOwnNodeId() {
            return own;
          }
        };
    context.setProtocol24(true);
    KadStoreManager store = new KadStoreManager(context, 1000, 10);
    List<KademliaId> locations = new java.util.ArrayList<>();
    for (int i = 0; i < 20; i++) {
      locations.add(new KademliaId());
      assertThat(store.put(unsigned(locations.get(i), i, System.currentTimeMillis(), 16))).isTrue();
    }
    for (int i = 0; i < 20; i++) {
      byte[] signerId = java.nio.ByteBuffer.allocate(32).putInt(i).array();
      assertThat(store.get(locations.get(i), signerId)).as("record %s", i).isNotNull();
    }
  }

  /** A record that is not signed, for the store alone. */
  private static StoredRecord unsigned(
      KademliaId location, int signer, long timestamp, int length) {
    return unsigned(location, signer, timestamp, length, CHANNEL, length);
  }

  private static StoredRecord unsigned(
      KademliaId location, int signer, long timestamp, int length, int kind, int storedSize) {
    byte[] signerId = java.nio.ByteBuffer.allocate(32).putInt(signer).array();
    byte[] content = length == 1 << 20 ? MEGABYTE : new byte[length];
    return new StoredRecord() {
      @Override
      public KademliaId getId() {
        return location;
      }

      @Override
      public byte[] signerId() {
        return signerId;
      }

      @Override
      public int kind() {
        return kind;
      }

      @Override
      public int storedSize() {
        return storedSize;
      }

      @Override
      public long getTimestamp() {
        return timestamp;
      }

      @Override
      public byte[] getContent() {
        return content;
      }

      @Override
      public void writeTo(KademliaStore.Builder store) {}

      @Override
      public void writeTo(KademliaGetAnswer.Builder answer) {}
    };
  }

  private static final byte[] MEGABYTE = new byte[1 << 20];

  @Test
  void anotherSignerAtTheSameLocationNeitherReplacesNorHides() {
    KadStoreManager store = node24().getKadStoreManager();
    DhtRecordV24 record = record(TestRecords.secret(), now() - 1_000, 1);
    StoredRecord other = unsigned(record.getId(), 1, now(), 10);

    assertThat(store.put(record)).isTrue();
    assertThat(store.put(other)).isTrue();

    assertThat(store.get(record.getId(), record.signerId())).isSameAs(record);
    assertThat(store.get(record.getId(), other.signerId())).isSameAs(other);
    assertThat(store.get(record.getId())).isNull();
  }

  @Test
  void theNewestOfAPairStaysAndAnOlderOneDoesNotComeBack() {
    KadStoreManager store = node24().getKadStoreManager();
    byte[] secret = TestRecords.secret();
    long time = Duration.ofDays(DhtRecordV24.dayOf(now())).toMillis();
    DhtRecordV24 older = record(secret, time, 1);
    DhtRecordV24 newer = record(secret, time + 1, 2);

    assertThat(store.put(older)).isTrue();
    assertThat(store.put(newer)).isTrue();
    assertThat(store.put(older)).isFalse();

    assertThat(store.get(newer.getId(), newer.signerId())).isSameAs(newer);
  }

  @Test
  void aLocationTakesEightSignersAndKeepsTheOnesItHas() {
    KadStoreManager store = node24().getKadStoreManager();
    KademliaId location = new KademliaId();
    long time = now() - 1_000;
    for (int signer = 0; signer < KadStoreManager.MAX_SIGNERS_PER_LOCATION; signer++) {
      assertThat(store.put(unsigned(location, signer, time, 10))).isTrue();
    }

    StoredRecord ninth = unsigned(location, 8, time, 10);
    assertThat(store.put(ninth)).isFalse();
    assertThat(store.get(location, ninth.signerId())).isNull();
    // a pair that is there is updated, another location has room
    assertThat(store.put(unsigned(location, 0, time + 1, 10))).isTrue();
    assertThat(store.put(unsigned(new KademliaId(), 8, time, 10))).isTrue();
  }

  @Test
  void aRecordThatExpiredFreesItsPlace() {
    KadStoreManager store = node24().getKadStoreManager();
    KademliaId location = new KademliaId();
    long almost = now() - Duration.ofDays(14).toMillis() + 200;
    StoredRecord first = unsigned(location, 0, almost, 10);
    assertThat(store.put(first)).isTrue();
    for (int signer = 1; signer < KadStoreManager.MAX_SIGNERS_PER_LOCATION; signer++) {
      assertThat(store.put(unsigned(location, signer, now(), 10))).isTrue();
    }

    while (store.get(location, first.signerId()) != null) {
      Thread.onSpinWait();
    }

    assertThat(store.put(unsigned(location, 8, now(), 10))).isTrue();
    assertThat(store.put(unsigned(location, 9, now(), 10))).isFalse();
  }

  @Test
  void thePairTakesAnUpdateOfTheSameKindOnly() {
    KadStoreManager store = node24().getKadStoreManager();
    KademliaId location = new KademliaId();
    long time = now() - 1_000;
    StoredRecord held = unsigned(location, 0, time, 10);
    assertThat(store.put(held)).isTrue();

    assertThat(store.put(unsigned(location, 0, time + 1, 10, MAILBOX, 10))).isFalse();

    assertThat(store.get(location, held.signerId())).isSameAs(held);
  }

  @Test
  void theSpaceLimitCountsTheSerializedLength() {
    KadStoreManager store = node24().getKadStoreManager();
    long time = now() - 1_000;
    int all = KadStoreManager.MAX_SIZE_V24;

    assertThat(store.put(unsigned(new KademliaId(), 0, time, 10, CHANNEL, all - 100))).isTrue();

    assertThat(store.put(unsigned(new KademliaId(), 1, time, 10, CHANNEL, 101))).isFalse();
    assertThat(store.put(unsigned(new KademliaId(), 1, time, 10, CHANNEL, 100))).isTrue();
  }

  /** Lets the next put of the store sweep it; the sweeps are 10 s apart. */
  private static void sweepOnNextPut(KadStoreManager store) throws ReflectiveOperationException {
    var lastCleanup = KadStoreManager.class.getDeclaredField("lastCleanup");
    lastCleanup.setAccessible(true);
    lastCleanup.set(store, 0L);
  }

  private static void assertOnePlaceFree(KadStoreManager store, KademliaId location) {
    assertThat(store.put(unsigned(location, 8, now(), 10))).isTrue();
    assertThat(store.put(unsigned(location, 9, now(), 10))).isFalse();
  }

  @Test
  void theSweepOfOldRecordsFreesTheirPlace() throws ReflectiveOperationException {
    KadStoreManager store = node24().getKadStoreManager();
    KademliaId location = new KademliaId();
    long end = now() + 200;
    assertThat(store.put(unsigned(location, 0, end - Duration.ofDays(14).toMillis(), 10))).isTrue();
    for (int signer = 1; signer < KadStoreManager.MAX_SIGNERS_PER_LOCATION; signer++) {
      assertThat(store.put(unsigned(location, signer, now(), 10))).isTrue();
    }
    while (now() <= end) {
      Thread.onSpinWait();
    }

    sweepOnNextPut(store);
    store.put(unsigned(new KademliaId(), 0, now(), 10));

    assertOnePlaceFree(store, location);
  }

  @Test
  void theSweepUnderSpacePressureFreesThePlaceOfADistantRecord()
      throws ReflectiveOperationException {
    ServerContext context = node24();
    KadStoreManager store = context.getKadStoreManager();
    // no identity of protocol 24 here: the own id is filed by hand
    KademliaId own = new KademliaId();
    var ownId = ServerContext.class.getDeclaredField("ownNodeIdV24");
    ownId.setAccessible(true);
    ownId.set(context, own);
    byte[] bytes = own.getBytes().clone();
    bytes[0] ^= (byte) 0x80;
    KademliaId far = new KademliaId(bytes);
    for (int i = 0; i < 11; i++) {
      assertThat(store.put(unsigned(new KademliaId(), i, now(), 1 << 20))).isTrue();
    }
    long old = now() - Duration.ofDays(2).toMillis();
    assertThat(store.put(unsigned(far, 0, old, 10))).isTrue();
    for (int signer = 1; signer < KadStoreManager.MAX_SIGNERS_PER_LOCATION; signer++) {
      assertThat(store.put(unsigned(far, signer, now(), 10))).isTrue();
    }

    sweepOnNextPut(store);
    store.put(unsigned(new KademliaId(), 0, now(), 10));

    assertOnePlaceFree(store, far);
  }

  private static KademliaStore store(int job, DhtRecord record) {
    return KademliaStore.newBuilder().setJobId(job).setRecord(record).build();
  }

  /** The number of JOB_ACKs the node answers the store of this record with. */
  private static int acks(ServerContext context, DhtRecord record)
      throws InvalidProtocolBufferException {
    Wire peer = new Wire();
    new KademliaCommandHandler(context).handleKademliaStore(peer, store(1, record).toByteArray());
    return peer.frames.size();
  }

  @Test
  void aRecordThatIsHeldAsNewIsAcknowledged() throws InvalidProtocolBufferException {
    ServerContext context = node24();
    byte[] secret = TestRecords.secret();
    long time = Duration.ofDays(DhtRecordV24.dayOf(now())).toMillis();
    DhtRecord older = record(secret, time, 1).toProto();
    DhtRecord newer = record(secret, time + 1, 2).toProto();

    assertThat(acks(context, newer)).isEqualTo(1);
    assertThat(acks(context, newer)).isEqualTo(1);
    assertThat(acks(context, older)).isEqualTo(1);
    // what is held is not verified again: a signature of another record passes
    assertThat(
            acks(
                context,
                newer.toBuilder()
                    .setSignature(record(secret, time, 3).toProto().getSignature())
                    .build()))
        .isEqualTo(1);
  }

  @Test
  void aRecordThatIsRefusedIsNotAcknowledged() throws InvalidProtocolBufferException {
    ServerContext context = node24();
    KadStoreManager store = context.getKadStoreManager();
    long time = now() - 1_000;
    DhtRecordV24 record = record(TestRecords.secret(), time, 1);

    // age
    assertThat(acks(context, record(TestRecords.secret(), now() + 3_600_000, 1).toProto()))
        .isZero();
    assertThat(
            acks(
                context,
                record(TestRecords.secret(), now() - Duration.ofDays(15).toMillis(), 1).toProto()))
        .isZero();
    // kind: the pair is held with another one
    StoredRecord other = new Delegate(record, MAILBOX);
    assertThat(store.put(other)).isTrue();
    assertThat(acks(context, record.toProto())).isZero();
    // room
    DhtRecordV24 late = record(TestRecords.secret(), time, 1);
    assertThat(
            store.put(
                unsigned(
                    new KademliaId(),
                    0,
                    time,
                    10,
                    CHANNEL,
                    KadStoreManager.MAX_SIZE_V24 - other.storedSize())))
        .isTrue();
    assertThat(acks(context, late.toProto())).isZero();
  }

  /** The place of a record, taken by a record of another kind. */
  private record Delegate(DhtRecordV24 of, int kind) implements StoredRecord {
    @Override
    public KademliaId getId() {
      return of.getId();
    }

    @Override
    public byte[] signerId() {
      return of.signerId();
    }

    @Override
    public long getTimestamp() {
      return of.getTimestamp();
    }

    @Override
    public byte[] getContent() {
      return of.getContent();
    }

    @Override
    public void writeTo(KademliaStore.Builder store) {}

    @Override
    public void writeTo(KademliaGetAnswer.Builder answer) {}
  }

  @Test
  void aFullStoreWithoutAnOwnIdKeepsItsLimit() throws ReflectiveOperationException {
    ServerContext context = new ServerContext();
    context.setProtocol24(true);
    assertThat(context.getOwnNodeId()).isNull();
    KadStoreManager store = context.getKadStoreManager();
    long time = now() - Duration.ofDays(2).toMillis();
    int megabytes = KadStoreManager.MAX_SIZE_V24 >> 20;
    for (int i = 0; i < megabytes; i++) {
      assertThat(store.put(unsigned(new KademliaId(), i, time, 1 << 20))).isTrue();
    }

    sweepOnNextPut(store);

    assertThat(store.put(unsigned(new KademliaId(), 99, time, 1))).isFalse();
  }

  @Test
  void aFullStoreTakesNoNewPairAndStillUpdatesTheOnesItHas() {
    KadStoreManager store = node24().getKadStoreManager();
    long time = now() - 1_000;
    List<StoredRecord> records = new ArrayList<>();
    for (int i = 0; i < KadStoreManager.MAX_SIZE_V24 >> 20; i++) {
      records.add(unsigned(new KademliaId(), i, time, 1 << 20));
      assertThat(store.put(records.get(i))).isTrue();
    }

    StoredRecord one = unsigned(new KademliaId(), 99, time, 1);
    assertThat(store.put(one)).isFalse();
    StoredRecord first = records.get(0);
    assertThat(store.put(unsigned(first.getId(), 0, time + 1, 1 << 20))).isTrue();
    assertThat(store.get(records.get(1).getId(), records.get(1).signerId())).isNotNull();
    // the update did not count twice, and a shorter one makes room
    assertThat(store.put(one)).isFalse();
    assertThat(store.put(unsigned(first.getId(), 0, time + 2, (1 << 20) - 1))).isTrue();
    assertThat(store.put(one)).isTrue();
  }

  @Test
  void aStoreHoldsOnlyTheRecordsOfItsProtocol() {
    KadStoreManager store24 = node24().getKadStoreManager();
    KadStoreManager store23 = ServerContext.buildDefaultServerContext().getKadStoreManager();
    NodeId author = NodeId.generateWithSimpleKey();
    KadContent old = new KadContent(author.exportPublic(), new byte[1]);
    old.signWith(author);
    DhtRecordV24 record = TestRecords.channelRecord();

    assertThat(store24.put(old)).isFalse();
    assertThat(store23.put(record)).isFalse();

    assertThat(store24.get(old.getId())).isNull();
    assertThat(store23.get(record.getId(), record.signerId())).isNull();
  }

  /** A peer that keeps what is queued for it. */
  private static final class Wire extends Peer {
    final List<byte[]> frames = new ArrayList<>();

    Wire() {
      super("127.0.0.1", 1, NodeId.generateWithSimpleKey());
      setConnected(true);
    }

    @Override
    public boolean isIntegrated() {
      return true;
    }

    @Override
    public boolean isAttachedNodeV24() {
      return true;
    }

    @Override
    public boolean fitsFrame(byte command, int bodyLength) {
      return true;
    }

    @Override
    public boolean enqueueFrame(byte command, byte[] payload) {
      return frames.add(payload);
    }

    @Override
    public boolean tryEnqueueFrame(
        byte command, byte[] payload, long time, java.util.concurrent.TimeUnit unit) {
      return frames.add(payload);
    }

    byte[] last() {
      return frames.get(frames.size() - 1);
    }
  }

  private static KademliaGet get(int job, KademliaId location, byte[] signerId) {
    return KademliaGet.newBuilder()
        .setJobId(job)
        .setSearchedId(
            KademliaIdProto.newBuilder().setKeyBytes(ByteString.copyFrom(location.getBytes())))
        .setSignerId(ByteString.copyFrom(signerId))
        .build();
  }

  @Test
  void aRecordIsStoredAskedForAndAnsweredBetweenTwoNodes() throws InvalidProtocolBufferException {
    ServerContext a = node24();
    ServerContext b = node24();
    Wire toB = new Wire();
    Wire toA = new Wire();
    a.getPeerList().add(toB);
    DhtRecordV24 record = TestRecords.channelRecord();

    KademliaInsertJob insert = new KademliaInsertJob(a, record);
    insert.init();
    insert.work();
    new KademliaCommandHandler(b).handleKademliaStore(toA, toB.last());

    assertThat(b.getKadStoreManager().get(record.getId(), record.signerId())).isNotNull();
    assertThat(toA.frames).hasSize(1); // the JOB_ACK
    KademliaStore sent = KademliaStore.parseFrom(toB.frames.get(0));
    assertThat(sent.getPublicKey().isEmpty()).isTrue();
    assertThat(sent.getContent().isEmpty()).isTrue();

    // the search of a, answered by b
    KademliaSearchJob search = new KademliaSearchJob(a, record.getId(), record.signerId());
    search.init();
    search.work();
    KademliaGet asked = KademliaGet.parseFrom(toB.last());
    assertThat(asked.getSignerId().toByteArray()).isEqualTo(record.signerId());
    new KademliaCommandHandler(b).handleKademliaGet(toA, toB.last());
    // the answer names the job of the request; the search is not started, so it is filed by hand
    a.getJobRegistry().register(4711, search);
    new KademliaCommandHandler(a)
        .handleKademliaGetAnswer(
            toB,
            KademliaGetAnswer.parseFrom(toA.last()).toBuilder()
                .setAckId(4711)
                .build()
                .toByteArray());

    assertThat(search.found()).map(StoredRecord::getContent).contains(record.getContent());
  }

  @Test
  void aRequestWithoutASignerIdAndAnOldStoreAreIgnored() throws InvalidProtocolBufferException {
    ServerContext context = node24();
    Wire peer = new Wire();
    KademliaCommandHandler handler = new KademliaCommandHandler(context);
    DhtRecordV24 record = TestRecords.channelRecord();
    context.getKadStoreManager().put(record);
    NodeId author = NodeId.generateWithSimpleKey();
    KadContent old = new KadContent(author.exportPublic(), new byte[1]);
    old.signWith(author);
    KademliaStore.Builder store = KademliaStore.newBuilder().setJobId(1);
    old.writeTo(store);

    handler.handleKademliaGet(peer, get(1, record.getId(), new byte[0]).toByteArray());
    handler.handleKademliaGet(peer, get(1, record.getId(), new byte[31]).toByteArray());
    handler.handleKademliaStore(peer, store.build().toByteArray());

    assertThat(peer.frames).isEmpty();
    assertThat(context.getKadStoreManager().get(old.getId())).isNull();
  }

  @Test
  void aNodeOfProtocol23IgnoresARecordOfProtocol24() throws InvalidProtocolBufferException {
    ServerContext context = ServerContext.buildDefaultServerContext();
    context.setSuiteRegistry(TestRecords.SUITES);
    Wire peer = new Wire();
    DhtRecordV24 record = TestRecords.channelRecord();
    KademliaStore.Builder store = KademliaStore.newBuilder().setJobId(1);
    record.writeTo(store);

    new KademliaCommandHandler(context).handleKademliaStore(peer, store.build().toByteArray());

    assertThat(peer.frames).isEmpty();
    assertThat(context.getKadStoreManager().get(record.getId(), record.signerId())).isNull();
  }

  @Test
  void aSearchTakesOnlyTheNewestRecordOfItsPair() {
    ServerContext context = node24();
    byte[] secret = TestRecords.secret();
    long time = Duration.ofDays(DhtRecordV24.dayOf(now())).toMillis();
    DhtRecordV24 record = record(secret, time + 1, 1);
    KademliaSearchJob search = new KademliaSearchJob(context, record.getId(), record.signerId());
    Wire peer = new Wire();

    search.answeredWith(unsigned(record.getId(), 1, now(), 10), peer);
    search.answeredWith(unsigned(new KademliaId(), 1, now(), 10), peer);
    assertThat(search.found()).isEmpty();
    search.answeredWith(record, peer);
    search.answeredWith(record(secret, time, 2), peer);

    assertThat(search.found()).containsSame(record);
  }

  @Test
  void thePauseBetweenSearchesCountsForEachPair() {
    ServerContext context = node24();
    context.getPeerList().add(new Wire());
    KademliaId location = new KademliaId();
    byte[] signer = new byte[32];
    byte[] other = new byte[32];
    other[0] = 1;
    List<String> failed = new ArrayList<>();

    for (byte[] searched : List.of(signer, other, signer)) {
      new KademliaSearchJob(context, location, searched) {
        @Override
        protected void fail() {
          failed.add(searched == signer ? "signer" : "other");
        }
      }.init();
    }

    assertThat(failed).containsExactly("signer");
  }

  @Test
  void usersOfProtocol23RecordsSendNothing() {
    ServerContext context = node24();
    Wire peer = new Wire();
    context.getPeerList().add(peer);
    NodeId author = NodeId.generateWithSimpleKey();
    KadContent old = new KadContent(author.exportPublic(), new byte[1]);
    old.signWith(author);
    List<Boolean> failed = new ArrayList<>();

    KademliaInsertJob insert = new KademliaInsertJob(context, old);
    insert.init();
    insert.work();
    KademliaSearchJob search =
        new KademliaSearchJob(context, old.getId()) {
          @Override
          protected void fail() {
            failed.add(true);
          }
        };
    search.init();
    search.work();

    assertThat(peer.frames).isEmpty();
    assertThat(failed).containsExactly(true);
  }

  @Test
  void lookupsForTwoSignersAtOneLocationDoNotMerge() {
    ServerContext node = ServerContext.buildDefaultServerContext();
    node.setProtocol24(true);
    node.setSuiteRegistry(TestRecords.SUITES);
    KademliaId location = new KademliaId();
    AckPath path =
        new ReturnPathV24(
            TestRecords.SUITES.onion(TestPolicies.O_C1).orElseThrow(),
            System.currentTimeMillis() / 1000 + 60,
            OhId.fromBytes(new byte[20]),
            new byte[16],
            List.of());
    byte[] signer = TestRecords.channelRecord().signerId();

    RecordLookupJob.lookup(node, location, signer, path);
    RecordLookupJob.lookup(node, location, signer, path);
    assertThat(node.getRecordLookupCoalescer().searchesScheduled()).isEqualTo(1);

    RecordLookupJob.lookup(node, location, TestRecords.channelRecord().signerId(), path);
    assertThat(node.getRecordLookupCoalescer().searchesScheduled()).isEqualTo(2);
  }
}
