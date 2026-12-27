package im.redpanda.crypto.proto;

import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import com.google.protobuf.Parser;
import com.google.protobuf.WireFormat;
import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.SuiteId;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

/**
 * Translates between the messages of {@code crypto.proto} and the types of {@code
 * im.redpanda.crypto}. What is checked: that the bytes parse as protobuf, that no varint of a
 * parsed message has more than 10 bytes, that a translated id is at most 0xFFFF, and that a
 * translated list of signatures is strictly ascending; a failure is a {@link
 * MalformedCryptoMessageException}.
 *
 * <p>Nothing else is checked here. The caller bounds the size of its input, and the value ranges of
 * the messages ({@code seq}, {@code not_after}, {@code epoch}) are not looked at. The id check sees
 * the value protobuf parsed: for a {@code uint32} field protobuf keeps only the low 32 bits of a
 * longer varint, so 0x1_0000_0181 on the wire reads as 0x0181.
 */
public final class CryptoProtoCodec {

  private static final int FINGERPRINT_LENGTH = 32;

  private CryptoProtoCodec() {}

  public static KeyBundle parseKeyBundle(byte[] bytes) throws MalformedCryptoMessageException {
    return parse(KeyBundle.parser(), KeyBundle.getDescriptor(), bytes);
  }

  public static SignedKeyBundle parseSignedKeyBundle(byte[] bytes)
      throws MalformedCryptoMessageException {
    return parse(SignedKeyBundle.parser(), SignedKeyBundle.getDescriptor(), bytes);
  }

  public static CryptoPolicy parseCryptoPolicy(byte[] bytes)
      throws MalformedCryptoMessageException {
    return parse(CryptoPolicy.parser(), CryptoPolicy.getDescriptor(), bytes);
  }

  public static SignedPolicy parseSignedPolicy(byte[] bytes)
      throws MalformedCryptoMessageException {
    return parse(SignedPolicy.parser(), SignedPolicy.getDescriptor(), bytes);
  }

  /** The block of an encoded {@code SignatureBlock} message; unknown fields are skipped. */
  public static im.redpanda.crypto.SignatureBlock parseSignatureBlock(byte[] bytes)
      throws MalformedCryptoMessageException {
    return fromProto(parse(SignatureBlock.parser(), SignatureBlock.getDescriptor(), bytes));
  }

  public static ClientHello parseClientHello(byte[] bytes) throws MalformedCryptoMessageException {
    return parse(ClientHello.parser(), ClientHello.getDescriptor(), bytes);
  }

  public static ServerHello parseServerHello(byte[] bytes) throws MalformedCryptoMessageException {
    return parse(ServerHello.parser(), ServerHello.getDescriptor(), bytes);
  }

  public static PolicyOffer parsePolicyOffer(byte[] bytes) throws MalformedCryptoMessageException {
    return parse(PolicyOffer.parser(), PolicyOffer.getDescriptor(), bytes);
  }

  /** Unlike the other methods also checks the value: an epoch is 1 to 2^63-1. */
  public static PolicyAnnounce parsePolicyAnnounce(byte[] bytes)
      throws MalformedCryptoMessageException {
    PolicyAnnounce announce = parse(PolicyAnnounce.parser(), PolicyAnnounce.getDescriptor(), bytes);
    // a uint64 above 2^63-1 reads as negative
    if (announce.getEpoch() < 1) {
      throw new MalformedCryptoMessageException("policy epoch out of range");
    }
    return announce;
  }

  public static PolicyAnswer parsePolicyAnswer(byte[] bytes)
      throws MalformedCryptoMessageException {
    return parse(PolicyAnswer.parser(), PolicyAnswer.getDescriptor(), bytes);
  }

  /** Unlike most methods also checks a value: a fingerprint has 32 bytes. */
  public static KeyBundleRequest parseKeyBundleRequest(byte[] bytes)
      throws MalformedCryptoMessageException {
    KeyBundleRequest request =
        parse(KeyBundleRequest.parser(), KeyBundleRequest.getDescriptor(), bytes);
    requireFingerprint(request.getFingerprint());
    return request;
  }

  public static KeyBundleAnswer parseKeyBundleAnswer(byte[] bytes)
      throws MalformedCryptoMessageException {
    KeyBundleAnswer answer =
        parse(KeyBundleAnswer.parser(), KeyBundleAnswer.getDescriptor(), bytes);
    requireFingerprint(answer.getFingerprint());
    return answer;
  }

  private static void requireFingerprint(ByteString bytes) throws MalformedCryptoMessageException {
    if (bytes.size() != FINGERPRINT_LENGTH) {
      throw new MalformedCryptoMessageException("a fingerprint has 32 bytes");
    }
  }

  public static Alert parseAlert(byte[] bytes) throws MalformedCryptoMessageException {
    return parse(Alert.parser(), Alert.getDescriptor(), bytes);
  }

  public static Identity parseIdentity(byte[] bytes) throws MalformedCryptoMessageException {
    return parse(Identity.parser(), Identity.getDescriptor(), bytes);
  }

  public static Verify parseVerify(byte[] bytes) throws MalformedCryptoMessageException {
    return parse(Verify.parser(), Verify.getDescriptor(), bytes);
  }

  public static Finished parseFinished(byte[] bytes) throws MalformedCryptoMessageException {
    return parse(Finished.parser(), Finished.getDescriptor(), bytes);
  }

  /** The id of a {@code uint32} field (negative as a Java {@code int} means above 2^31). */
  public static AlgId algId(int wire) throws MalformedCryptoMessageException {
    return AlgId.readFrom(idBytes(wire));
  }

  /** The id of a {@code uint32} field. */
  public static SuiteId suiteId(int wire) throws MalformedCryptoMessageException {
    return SuiteId.readFrom(idBytes(wire));
  }

  public static int wireValue(AlgId id) {
    ByteBuffer buffer = ByteBuffer.allocate(AlgId.ENCODED_LENGTH);
    id.writeTo(buffer);
    return buffer.getShort(0) & 0xFFFF;
  }

  public static int wireValue(SuiteId id) {
    ByteBuffer buffer = ByteBuffer.allocate(SuiteId.ENCODED_LENGTH);
    id.writeTo(buffer);
    return buffer.getShort(0) & 0xFFFF;
  }

  /** The handle is not validated: only the port of its algorithm can check the key bytes. */
  public static PublicKey publicKey(TypedKey key) throws MalformedCryptoMessageException {
    return new PublicKey(algId(key.getAlgId()), key.getKey().toByteArray());
  }

  public static TypedKey toProto(PublicKey key) {
    return TypedKey.newBuilder()
        .setAlgId(wireValue(key.algId()))
        .setKey(ByteString.copyFrom(key.bytes()))
        .build();
  }

  public static im.redpanda.crypto.SignatureBlock fromProto(SignatureBlock block)
      throws MalformedCryptoMessageException {
    return signatureBlock(block.getSigsList());
  }

  /** The block of a {@code repeated Signature} field, which must be strictly ascending. */
  public static im.redpanda.crypto.SignatureBlock signatureBlock(List<Signature> signatures)
      throws MalformedCryptoMessageException {
    List<im.redpanda.crypto.SignatureBlock.Entry> entries = new ArrayList<>();
    for (Signature signature : signatures) {
      entries.add(
          new im.redpanda.crypto.SignatureBlock.Entry(
              algId(signature.getAlgId()), signature.getSig().toByteArray()));
    }
    try {
      return new im.redpanda.crypto.SignatureBlock(entries);
    } catch (IllegalArgumentException e) {
      throw new MalformedCryptoMessageException("signature block not strictly ascending", e);
    }
  }

  public static SignatureBlock toProto(im.redpanda.crypto.SignatureBlock block) {
    return SignatureBlock.newBuilder().addAllSigs(signatures(block)).build();
  }

  /** The entries of a block as the values of a {@code repeated Signature} field. */
  public static List<Signature> signatures(im.redpanda.crypto.SignatureBlock block) {
    List<Signature> signatures = new ArrayList<>();
    for (im.redpanda.crypto.SignatureBlock.Entry entry : block.entries()) {
      signatures.add(
          Signature.newBuilder()
              .setAlgId(wireValue(entry.algId()))
              .setSig(ByteString.copyFrom(entry.signature()))
              .build());
    }
    return signatures;
  }

  /**
   * Fails unless the bytes are a message of the type of {@code prototype} without a varint of more
   * than 10 bytes: the reading rule for messages that are parsed elsewhere.
   */
  public static void requireWellFormed(Message prototype, byte[] bytes)
      throws MalformedCryptoMessageException {
    parse(prototype.getParserForType(), prototype.getDescriptorForType(), bytes);
  }

  private static <T extends Message> T parse(Parser<T> parser, Descriptor type, byte[] bytes)
      throws MalformedCryptoMessageException {
    T message;
    try {
      message = parser.parseFrom(bytes);
    } catch (InvalidProtocolBufferException e) {
      throw new MalformedCryptoMessageException("not a " + type.getName(), e);
    }
    requireVarintLengths(ByteBuffer.wrap(bytes), type);
    return message;
  }

  /**
   * protobuf-java does not refuse every varint of more than 10 bytes: it may read the value of a
   * {@code uint64} or unknown field as ending at a tenth byte that says another one follows.
   *
   * @param in a message that protobuf has parsed as {@code type}, so its structure is sound
   */
  private static void requireVarintLengths(ByteBuffer in, Descriptor type)
      throws MalformedCryptoMessageException {
    int groups = 0; // the fields of an unknown group are none of the fields of type
    while (in.hasRemaining()) {
      int tag = (int) varint(in);
      switch (WireFormat.getTagWireType(tag)) {
        case WireFormat.WIRETYPE_VARINT -> varint(in);
        case WireFormat.WIRETYPE_FIXED64 -> in.position(in.position() + Long.BYTES);
        case WireFormat.WIRETYPE_FIXED32 -> in.position(in.position() + Integer.BYTES);
        case WireFormat.WIRETYPE_START_GROUP -> groups++;
        case WireFormat.WIRETYPE_END_GROUP -> groups--;
        default -> {
          int length = (int) varint(in);
          FieldDescriptor field =
              groups == 0 ? type.findFieldByNumber(WireFormat.getTagFieldNumber(tag)) : null;
          if (field != null && field.getType() == FieldDescriptor.Type.MESSAGE) {
            requireVarintLengths(in.slice(in.position(), length), field.getMessageType());
          }
          in.position(in.position() + length);
        }
      }
    }
  }

  private static long varint(ByteBuffer in) throws MalformedCryptoMessageException {
    long value = 0;
    for (int shift = 0; shift < 70; shift += 7) {
      byte next = in.get();
      value |= (long) (next & 0x7f) << shift;
      if (next >= 0) {
        return value;
      }
    }
    throw new MalformedCryptoMessageException("varint of more than 10 bytes");
  }

  private static ByteBuffer idBytes(int wire) throws MalformedCryptoMessageException {
    if (wire >>> 16 != 0) {
      throw new MalformedCryptoMessageException(
          "id is not an unsigned 16-bit value: " + Integer.toUnsignedString(wire));
    }
    return ByteBuffer.allocate(Short.BYTES).putShort(0, (short) wire);
  }
}
