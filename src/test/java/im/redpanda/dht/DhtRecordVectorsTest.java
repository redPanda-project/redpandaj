package im.redpanda.dht;

import static im.redpanda.testutil.VectorInputs.hex;
import static org.assertj.core.api.Assertions.assertThat;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.protobuf.ByteString;
import com.google.protobuf.UnknownFieldSet;
import im.redpanda.core.ServerContext;
import im.redpanda.crypto.identity.DirectSigner;
import im.redpanda.crypto.proto.CryptoProtoCodec;
import im.redpanda.crypto.proto.Signature;
import im.redpanda.crypto.suite.OnionSuite;
import im.redpanda.crypto.suite.TestSuites;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.crypt.Sha256Hash;
import im.redpanda.mailbox.OhId;
import im.redpanda.mailbox.ReturnPathV24;
import im.redpanda.outbound.v1.OhNodeRecord;
import im.redpanda.proto.DhtRecord;
import im.redpanda.proto.KademliaStore;
import im.redpanda.routing.FlaschenpostV2;
import im.redpanda.testutil.VectorInputs;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * {@code dht-record-v24.json}: a record of each kind with what it is made of, the commands that
 * carry it, and records a receiver does not take. The generator derives location, signer seed and
 * signed bytes itself, as commands.proto says.
 */
class DhtRecordVectorsTest {

  private static final VectorInputs INPUTS = new VectorInputs("dht-record-v24.json");
  private static final long NOW = 1_800_000_000_000L;
  private static final long DAY_MS = 86_400_000L;
  private static final int CHANNEL = DhtRecordV24.KIND_CHANNEL;
  private static final int MAILBOX = DhtRecordV24.KIND_MAILBOX;

  @Test
  void theCommittedFileMatchesTheGenerator() throws Exception {
    INPUTS.checkOrWrite(generate());
  }

  // ---- generator

  /** The parts of one record; a negative case changes some before it is signed. */
  private static final class Draft {
    int kind;
    byte[] secret;
    long timestamp = NOW - 60_000;
    long day;
    byte[] location;
    DirectSigner signer;
    byte[] content;

    Draft(int kind) {
      this.kind = kind;
      secret = secret(kind, 0);
      day = timestamp / DAY_MS;
      location = location(kind, secret, day);
      signer = signer(kind, secret, day);
      content = content(kind, secret, timestamp);
    }

    byte[] message() {
      byte[] tlv = signer.identity().tlv();
      ByteBuffer message =
          ByteBuffer.allocate(2 + tlv.length + 1 + location.length + 8 + content.length);
      message.putShort((short) tlv.length).put(tlv).put((byte) kind).put(location);
      return message.putLong(timestamp).put(content).array();
    }

    DhtRecord record() {
      return DhtRecord.newBuilder()
          .setKind(kind)
          .setLocation(ByteString.copyFrom(location))
          .setTimestampMs(timestamp)
          .addAllKeys(signer.identity().toProto())
          .setContent(ByteString.copyFrom(content))
          .setSignature(
              CryptoProtoCodec.toProto(
                  signer.sign("dht record".getBytes(StandardCharsets.US_ASCII), message())))
          .build();
    }
  }

  private static byte[] secret(int kind, int index) {
    // a channel secret has 32 bytes, an oh_id 20
    return INPUTS.derive(
        kind == CHANNEL ? "channelSecret" : "ohId", index, kind == CHANNEL ? 32 : 20);
  }

  private static byte[] hash(String prefix, int kind, long day, byte[] secret) {
    byte[] tag = prefix.getBytes(StandardCharsets.US_ASCII);
    ByteBuffer input = ByteBuffer.allocate(tag.length + 1 + 4 + secret.length);
    input.put(tag).put((byte) kind).putInt((int) day).put(secret);
    return Sha256Hash.create(input.array()).getBytes();
  }

  private static byte[] location(int kind, byte[] secret, long day) {
    return Arrays.copyOf(hash("redpanda.dht.location.v24", kind, day, secret), 20);
  }

  private static byte[] seed(int kind, byte[] secret, long day) {
    return hash("redpanda.dht.signer.v24", kind, day, secret);
  }

  private static DirectSigner signer(int kind, byte[] secret, long day) {
    return DirectSigner.fromSeed(TestRecords.SUITES, seed(kind, secret, day));
  }

  /** 1024 opaque bytes, or the announcement of the mailbox padded to 256. */
  private static byte[] content(int kind, byte[] secret, long timestamp) {
    if (kind == CHANNEL) {
      return INPUTS.derive("channelContent", 0, 1024);
    }
    OhNodeRecord.Builder record =
        OhNodeRecord.newBuilder()
            .setOhIdHash(ByteString.copyFrom(Sha256Hash.create(secret).getBytes()))
            .setNodeId(ByteString.copyFrom(INPUTS.derive("hostNodeId", 0, 20)))
            .setAnnouncedAtMs(timestamp);
    for (int length = 0; ; length++) {
      byte[] bytes =
          record
              .setPadding(ByteString.copyFrom(INPUTS.derive("padding", 0, length)))
              .build()
              .toByteArray();
      if (bytes.length >= 256) {
        assertThat(bytes).hasSize(256);
        return bytes;
      }
    }
  }

  private static ReturnPathV24 returnPath() {
    OnionSuite suite =
        TestSuites.standardRegistry().onion(im.redpanda.crypto.SuiteId.of(0x0201)).orElseThrow();
    return new ReturnPathV24(
        suite,
        NOW / 1000 + 3600,
        OhId.fromBytes(INPUTS.derive("ackOhId", 0, 20)),
        INPUTS.derive("ackSessionTag", 0, 16),
        List.of());
  }

  private static JsonObject generate() {
    JsonObject root = INPUTS.root();
    root.addProperty("note", "Test keys only. Times are Unix milliseconds, days count from 1970.");
    root.addProperty("now", NOW);
    root.addProperty("returnPath", hex(returnPath().serialize()));

    JsonArray records = new JsonArray();
    for (int kind : new int[] {CHANNEL, MAILBOX}) {
      records.add(positive(new Draft(kind)));
    }
    root.add("records", records);

    JsonArray negative = new JsonArray();
    for (int kind : new int[] {CHANNEL, MAILBOX}) {
      negative(negative, kind);
    }
    root.add("negative", negative);
    return root;
  }

  private static JsonObject positive(Draft draft) {
    DhtRecord record = draft.record();
    JsonObject entry = new JsonObject();
    entry.addProperty("kind", draft.kind);
    entry.addProperty("secret", hex(draft.secret));
    entry.addProperty("day", draft.day);
    entry.addProperty("timestampMs", draft.timestamp);
    entry.addProperty("location", hex(draft.location));
    entry.addProperty("signerSeed", hex(seed(draft.kind, draft.secret, draft.day)));
    entry.addProperty(
        "signerKey", hex(draft.signer.identity().toProto().get(0).getKey().toByteArray()));
    entry.addProperty("signerId", hex(draft.signer.identity().signerId()));
    entry.addProperty("content", hex(draft.content));
    entry.addProperty("message", hex(draft.message()));
    entry.addProperty("record", hex(record.toByteArray()));

    byte[] store = KademliaStore.newBuilder().setRecord(record).build().toByteArray();
    if (draft.kind == CHANNEL) {
      // a light client stores and looks up channel records only
      entry.addProperty(
          "recordStoreCommand",
          hex(
              ByteBuffer.allocate(1 + 4 + store.length)
                  .put(FlaschenpostV2.CMD_RECORD_STORE)
                  .putInt(store.length)
                  .put(store)
                  .array()));
      byte[] path = returnPath().serialize();
      entry.addProperty(
          "recordLookupCommand",
          hex(
              ByteBuffer.allocate(1 + 20 + 32 + path.length)
                  .put(FlaschenpostV2.CMD_RECORD_LOOKUP)
                  .put(draft.location)
                  .put(draft.signer.identity().signerId())
                  .put(path)
                  .array()));
      entry.addProperty(
          "foundAnswer",
          hex(ByteBuffer.allocate(1 + store.length).put((byte) 1).put(store).array()));
      entry.addProperty("notFoundAnswer", "00");
    }
    return entry;
  }

  private static void add(JsonArray cases, String name, Draft of, String expect, DhtRecord record) {
    JsonObject entry = new JsonObject();
    entry.addProperty("name", (of.kind == MAILBOX ? "mailbox-" : "channel-") + name);
    // the record that was looked for
    entry.addProperty("expectedKind", of.kind);
    entry.addProperty("secret", hex(of.secret));
    entry.addProperty("day", of.day);
    entry.addProperty("expect", expect);
    entry.addProperty("record", hex(record.toByteArray()));
    cases.add(entry);
  }

  private static void negative(JsonArray cases, int kind) {
    Draft wanted = new Draft(kind);
    DhtRecord good = wanted.record();

    for (int off : new int[] {-1, 1}) {
      Draft draft = new Draft(kind);
      draft.content = Arrays.copyOf(draft.content, draft.content.length + off);
      add(
          cases,
          off < 0 ? "contentOneByteShort" : "contentOneByteLong",
          wanted,
          "invalid",
          draft.record());
    }
    add(
        cases,
        "kindSwapped",
        wanted,
        "invalid",
        good.toBuilder().setKind(kind == CHANNEL ? MAILBOX : CHANNEL).build());
    Signature signature = good.getSignature().getSigs(0);
    byte[] changed = signature.getSig().toByteArray();
    changed[changed.length - 1] ^= 1;
    add(
        cases,
        "changedSignature",
        wanted,
        "invalid",
        good.toBuilder()
            .setSignature(
                good.getSignature().toBuilder()
                    .setSigs(0, signature.toBuilder().setSig(ByteString.copyFrom(changed))))
            .build());

    // validly signed, but not the record of this secret and day
    Draft draft = new Draft(kind);
    draft.location = location(kind, draft.secret, draft.day + 1);
    add(cases, "locationOfAnotherDay", wanted, "other_record", draft.record());
    draft = new Draft(kind);
    draft.location = location(kind, secret(kind, 1), draft.day);
    add(cases, "locationOfAnotherSecret", wanted, "other_record", draft.record());
    draft = new Draft(kind);
    draft.signer = signer(kind, secret(kind, 1), draft.day);
    add(cases, "anotherSigner", wanted, "other_record", draft.record());

    UnknownFieldSet extra =
        UnknownFieldSet.newBuilder()
            .addField(99, UnknownFieldSet.Field.newBuilder().addVarint(1).build())
            .build();
    add(
        cases,
        "unknownFields",
        wanted,
        "canonical",
        good.toBuilder().setUnknownFields(extra).build());

    // signed for the day of their own timestamp; a node judges their age
    for (long timestamp : new long[] {NOW + 16 * 60_000, NOW - 15 * DAY_MS}) {
      draft = new Draft(kind);
      draft.timestamp = timestamp;
      draft.day = timestamp / DAY_MS;
      draft.location = location(kind, draft.secret, draft.day);
      draft.signer = signer(kind, draft.secret, draft.day);
      add(
          cases,
          timestamp > NOW ? "tooFarAhead" : "expired",
          draft,
          timestamp > NOW ? "future" : "expired",
          draft.record());
    }
  }

  // ---- judged by the production code

  @Test
  void everyRecordIsReadStoredAndFound() throws Exception {
    for (JsonObject file : INPUTS.committedFiles()) {
      assertThat(file.getAsJsonArray("records")).isNotEmpty();
      for (JsonElement element : file.getAsJsonArray("records")) {
        JsonObject entry = element.getAsJsonObject();
        int kind = entry.get("kind").getAsInt();
        long day = entry.get("day").getAsLong();
        byte[] secret = hex(entry, "secret");
        DhtRecordV24 record =
            DhtRecordV24.read(TestRecords.SUITES, DhtRecord.parseFrom(hex(entry, "record")))
                .orElseThrow();

        assertThat(DhtRecordV24.location(kind, secret, day).getBytes())
            .isEqualTo(hex(entry, "location"))
            .isEqualTo(record.getId().getBytes());
        assertThat(DhtRecordV24.signer(TestRecords.SUITES, kind, secret, day).identity().signerId())
            .isEqualTo(hex(entry, "signerId"))
            .isEqualTo(record.signerId());
        assertThat(record.getContent()).isEqualTo(hex(entry, "content"));
        assertThat(record.getTimestamp()).isEqualTo(entry.get("timestampMs").getAsLong());
        assertThat(record.toProto().toByteArray()).isEqualTo(hex(entry, "record"));
        // what the node itself signs for these inputs is the same, Ed25519 being deterministic
        assertThat(
                DhtRecordV24.create(
                        TestRecords.SUITES,
                        kind,
                        secret,
                        record.getContent(),
                        record.getTimestamp())
                    .toProto()
                    .toByteArray())
            .isEqualTo(hex(entry, "record"));

        assertThat(entry.has("recordStoreCommand")).isEqualTo(kind == DhtRecordV24.KIND_CHANNEL);
        if (kind == DhtRecordV24.KIND_CHANNEL) {
          ByteBuffer store = ByteBuffer.wrap(hex(entry, "recordStoreCommand"));
          assertThat(store.get()).isEqualTo(FlaschenpostV2.CMD_RECORD_STORE);
          byte[] message = new byte[store.getInt()];
          store.get(message);
          assertThat(KademliaStore.parseFrom(message).getRecord()).isEqualTo(record.toProto());
          ByteBuffer lookup = ByteBuffer.wrap(hex(entry, "recordLookupCommand"));
          assertThat(lookup.get()).isEqualTo(FlaschenpostV2.CMD_RECORD_LOOKUP);
          assertThat(KademliaId.fromBuffer(lookup)).isEqualTo(record.getId());
          byte[] signerId = new byte[32];
          lookup.get(signerId);
          assertThat(signerId).isEqualTo(record.signerId());
          assertThat(ReturnPathV24.parse(TestSuites.standardRegistry(), lookup).serialize())
              .isEqualTo(hex(file, "returnPath"));
          assertThat(lookup.hasRemaining()).isFalse();
          assertThat(RecordLookupJob.answer(record)).isEqualTo(hex(entry, "foundAnswer"));
          assertThat(RecordLookupJob.answer(null)).isEqualTo(hex(entry, "notFoundAnswer"));
        }
      }
    }
  }

  @Test
  void everyRefusedRecordIsRefusedAsTheFileSays() throws Exception {
    for (JsonObject file : INPUTS.committedFiles()) {
      long now = file.get("now").getAsLong();
      // the Java file has them, see the drift check; one made elsewhere may do without
      JsonArray cases = file.has("negative") ? file.getAsJsonArray("negative") : new JsonArray();
      for (JsonElement element : cases) {
        judge(element.getAsJsonObject(), now);
      }
    }
  }

  private static void judge(JsonObject refused, long now) throws Exception {
    String name = refused.get("name").getAsString();
    DhtRecord message = DhtRecord.parseFrom(hex(refused, "record"));
    var read = DhtRecordV24.read(TestRecords.SUITES, message);
    if (refused.get("expect").getAsString().equals("invalid")) {
      assertThat(read).as(name).isEmpty();
      return;
    }
    DhtRecordV24 record = read.orElseThrow(() -> new AssertionError(name));
    int kind = refused.get("expectedKind").getAsInt();
    long day = refused.get("day").getAsLong();
    byte[] secret = hex(refused, "secret");
    KademliaId location = DhtRecordV24.location(kind, secret, day);
    byte[] signerId =
        DhtRecordV24.signer(TestRecords.SUITES, kind, secret, day).identity().signerId();
    switch (refused.get("expect").getAsString()) {
      case "other_record" -> {
        // a node may hold it, but whoever looks for this secret and day does not get it
        assertThat(record.key()).as(name).isNotEqualTo(StoredRecord.Key.of(location, signerId));
      }
      case "canonical" ->
          assertThat(record.toProto().toByteArray())
              .as(name)
              .isNotEqualTo(message.toByteArray())
              .isEqualTo(
                  message.toBuilder()
                      .setUnknownFields(UnknownFieldSet.getDefaultInstance())
                      .build()
                      .toByteArray());
      case "future", "expired" -> {
        assertThat(record.key()).as(name).isEqualTo(StoredRecord.Key.of(location, signerId));
        boolean future = refused.get("expect").getAsString().equals("future");
        if (kind == CHANNEL) {
          assertThat(ChannelDht.checkBeforeSignature(message, now))
              .as(name)
              .isEqualTo(
                  future
                      ? ChannelDht.RecordValidation.FUTURE_DATED
                      : ChannelDht.RecordValidation.EXPIRED);
        }
        // the store goes by the clock of this machine, so the age is taken relative to it
        long age = now - record.getTimestamp();
        ServerContext node = ServerContext.buildDefaultServerContext();
        node.setProtocol24(true);
        node.setSuiteRegistry(TestRecords.SUITES);
        DhtRecordV24 aged =
            DhtRecordV24.create(
                TestRecords.SUITES,
                kind,
                secret,
                record.getContent(),
                System.currentTimeMillis() - age);
        assertThat(node.getKadStoreManager().put(aged)).as(name).isFalse();
      }
      default -> throw new AssertionError("unknown expectation in " + name);
    }
  }
}
