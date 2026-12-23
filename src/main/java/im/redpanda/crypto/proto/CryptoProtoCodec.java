package im.redpanda.crypto.proto;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.SuiteId;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

/**
 * Translates between the messages of {@code crypto.proto} and the types of {@code
 * im.redpanda.crypto}. What is checked: that the bytes parse as protobuf, that a translated id is
 * at most 0xFFFF, and that a translated list of signatures is strictly ascending; a failure is a
 * {@link MalformedCryptoMessageException}.
 *
 * <p>Nothing else is checked here. The caller bounds the size of its input, and the value ranges of
 * the messages ({@code seq}, {@code not_after}, {@code epoch}) are not looked at. The id check sees
 * the value protobuf parsed: for a {@code uint32} field protobuf keeps only the low 32 bits of a
 * longer varint, so 0x1_0000_0181 on the wire reads as 0x0181.
 */
public final class CryptoProtoCodec {

  private CryptoProtoCodec() {}

  public static KeyBundle parseKeyBundle(byte[] bytes) throws MalformedCryptoMessageException {
    try {
      return KeyBundle.parseFrom(bytes);
    } catch (InvalidProtocolBufferException e) {
      throw new MalformedCryptoMessageException("not a KeyBundle", e);
    }
  }

  public static SignedKeyBundle parseSignedKeyBundle(byte[] bytes)
      throws MalformedCryptoMessageException {
    try {
      return SignedKeyBundle.parseFrom(bytes);
    } catch (InvalidProtocolBufferException e) {
      throw new MalformedCryptoMessageException("not a SignedKeyBundle", e);
    }
  }

  public static CryptoPolicy parseCryptoPolicy(byte[] bytes)
      throws MalformedCryptoMessageException {
    try {
      return CryptoPolicy.parseFrom(bytes);
    } catch (InvalidProtocolBufferException e) {
      throw new MalformedCryptoMessageException("not a CryptoPolicy", e);
    }
  }

  public static SignedPolicy parseSignedPolicy(byte[] bytes)
      throws MalformedCryptoMessageException {
    try {
      return SignedPolicy.parseFrom(bytes);
    } catch (InvalidProtocolBufferException e) {
      throw new MalformedCryptoMessageException("not a SignedPolicy", e);
    }
  }

  /** The block of an encoded {@code SignatureBlock} message; unknown fields are skipped. */
  public static im.redpanda.crypto.SignatureBlock parseSignatureBlock(byte[] bytes)
      throws MalformedCryptoMessageException {
    try {
      return fromProto(SignatureBlock.parseFrom(bytes));
    } catch (InvalidProtocolBufferException e) {
      throw new MalformedCryptoMessageException("not a SignatureBlock", e);
    }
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

  private static ByteBuffer idBytes(int wire) throws MalformedCryptoMessageException {
    if (wire >>> 16 != 0) {
      throw new MalformedCryptoMessageException(
          "id is not an unsigned 16-bit value: " + Integer.toUnsignedString(wire));
    }
    return ByteBuffer.allocate(Short.BYTES).putShort(0, (short) wire);
  }
}
