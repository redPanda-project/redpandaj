package im.redpanda.dht;

import com.google.protobuf.ByteString;
import im.redpanda.crypto.identity.DirectIdentity;
import im.redpanda.crypto.identity.DirectSigner;
import im.redpanda.crypto.proto.CryptoProtoCodec;
import im.redpanda.crypto.proto.MalformedCryptoMessageException;
import im.redpanda.crypto.suite.DhtRecordLimits;
import im.redpanda.crypto.suite.SuiteRegistry;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.crypt.Sha256Hash;
import im.redpanda.proto.DhtRecord;
import im.redpanda.proto.KademliaGetAnswer;
import im.redpanda.proto.KademliaStore;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.InvalidKeyException;
import java.time.Duration;
import java.util.Optional;

/**
 * A DHT record of protocol 24, see {@code DhtRecord} in {@code commands.proto} for the format. An
 * instance is either built and signed here or has passed every check of {@link #read}.
 */
public final class DhtRecordV24 implements StoredRecord {

  public static final int KIND_CHANNEL = 1;
  public static final int KIND_MAILBOX = 2;

  private static final byte[] LOCATION_PREFIX = ascii("redpanda.dht.location.v24");
  private static final byte[] SIGNER_PREFIX = ascii("redpanda.dht.signer.v24");
  private static final byte[] SIGNATURE_CONTEXT = ascii("dht record");
  private static final long DAY_MS = Duration.ofDays(1).toMillis();

  private final KademliaId location;
  private final byte[] signerId;
  private final long timestamp;
  private final byte[] content;
  private final DhtRecord proto;

  private DhtRecordV24(DirectIdentity identity, DhtRecord proto) {
    this.location = new KademliaId(proto.getLocation().toByteArray());
    this.signerId = identity.signerId();
    this.timestamp = proto.getTimestampMs();
    this.content = proto.getContent().toByteArray();
    this.proto = proto;
  }

  /** The day of a timestamp: UTC days since 1970. */
  public static long dayOf(long timestampMs) {
    return Math.floorDiv(timestampMs, DAY_MS);
  }

  /** Where the record of this secret is on this day. */
  public static KademliaId location(int kind, byte[] secret, long day) {
    return KademliaId.fromFirstBytes(hash(LOCATION_PREFIX, kind, day, secret));
  }

  /** Who signs the record of this secret on this day. */
  public static DirectSigner signer(SuiteRegistry registry, int kind, byte[] secret, long day) {
    return DirectSigner.fromSeed(registry, hash(SIGNER_PREFIX, kind, day, secret));
  }

  /**
   * The signed record of this secret for the day of the timestamp.
   *
   * @throws IllegalArgumentException if the kind is unknown, the content has not its length or the
   *     timestamp is negative
   */
  public static DhtRecordV24 create(
      SuiteRegistry registry, int kind, byte[] secret, byte[] content, long timestampMs) {
    if (timestampMs < 0 || content.length != contentLength(kind)) {
      throw new IllegalArgumentException("not a DHT record of kind " + kind);
    }
    long day = dayOf(timestampMs);
    KademliaId location = location(kind, secret, day);
    DirectSigner signer = signer(registry, kind, secret, day);
    DirectIdentity identity = signer.identity();
    byte[] message = signedMessage(identity, kind, location.getBytes(), timestampMs, content);
    return new DhtRecordV24(
        identity,
        DhtRecord.newBuilder()
            .setKind(kind)
            .setLocation(ByteString.copyFrom(location.getBytes()))
            .setTimestampMs(timestampMs)
            .addAllKeys(identity.toProto())
            .setContent(ByteString.copyFrom(content))
            .setSignature(CryptoProtoCodec.toProto(signer.sign(SIGNATURE_CONTEXT, message)))
            .build());
  }

  /** The record of a message, or empty if it is not a valid one. */
  public static Optional<DhtRecordV24> read(SuiteRegistry registry, DhtRecord proto) {
    int kind = proto.getKind();
    int length = contentLength(kind);
    if (length == 0
        || proto.getLocation().size() != KademliaId.ID_LENGTH_BYTES
        || proto.getTimestampMs() < 0
        || proto.getContent().size() != length) {
      return Optional.empty();
    }
    try {
      DirectIdentity identity = DirectIdentity.fromProto(registry, proto.getKeysList());
      byte[] message =
          signedMessage(
              identity,
              kind,
              proto.getLocation().toByteArray(),
              proto.getTimestampMs(),
              proto.getContent().toByteArray());
      // the most expensive check last
      return identity.verify(
              SIGNATURE_CONTEXT, message, CryptoProtoCodec.fromProto(proto.getSignature()))
          ? Optional.of(new DhtRecordV24(identity, proto))
          : Optional.empty();
    } catch (InvalidKeyException | MalformedCryptoMessageException e) {
      return Optional.empty();
    }
  }

  /** The content length of a kind, 0 for an unknown one. */
  private static int contentLength(int kind) {
    return switch (kind) {
      case KIND_CHANNEL -> DhtRecordLimits.STANDARD.channelRecordBytes();
      case KIND_MAILBOX -> DhtRecordLimits.STANDARD.mailboxRecordBytes();
      default -> 0;
    };
  }

  private static byte[] hash(byte[] prefix, int kind, long day, byte[] secret) {
    ByteBuffer input = ByteBuffer.allocate(prefix.length + 1 + 4 + secret.length);
    input.put(prefix).put((byte) kind).putInt((int) day).put(secret);
    return Sha256Hash.create(input.array()).getBytes();
  }

  private static byte[] signedMessage(
      DirectIdentity identity, int kind, byte[] location, long timestampMs, byte[] content) {
    byte[] tlv = identity.tlv();
    ByteBuffer message =
        ByteBuffer.allocate(2 + tlv.length + 1 + location.length + 8 + content.length);
    message.putShort((short) tlv.length).put(tlv).put((byte) kind).put(location);
    message.putLong(timestampMs).put(content);
    return message.array();
  }

  private static byte[] ascii(String text) {
    return text.getBytes(StandardCharsets.US_ASCII);
  }

  @Override
  public KademliaId getId() {
    return location;
  }

  @Override
  public byte[] signerId() {
    return signerId.clone();
  }

  @Override
  public long getTimestamp() {
    return timestamp;
  }

  @Override
  public byte[] getContent() {
    return content;
  }

  public int kind() {
    return proto.getKind();
  }

  public DhtRecord toProto() {
    return proto;
  }

  @Override
  public void writeTo(KademliaStore.Builder store) {
    store.setRecord(proto);
  }

  @Override
  public void writeTo(KademliaGetAnswer.Builder answer) {
    answer.setRecord(proto);
  }
}
