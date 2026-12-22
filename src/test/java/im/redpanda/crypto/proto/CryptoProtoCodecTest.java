package im.redpanda.crypto.proto;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.UnknownFieldSet;
import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.SuiteId;
import java.util.HexFormat;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class CryptoProtoCodecTest {

  @ParameterizedTest
  @ValueSource(ints = {0, 1, 0x0181, 0x7FFF, 0x8000, 0xFFFF})
  void idsRoundTrip(int wire) throws Exception {
    assertThat(CryptoProtoCodec.algId(wire)).isEqualTo(AlgId.of(wire));
    assertThat(CryptoProtoCodec.suiteId(wire)).isEqualTo(SuiteId.of(wire));
    assertThat(CryptoProtoCodec.wireValue(AlgId.of(wire))).isEqualTo(wire);
    assertThat(CryptoProtoCodec.wireValue(SuiteId.of(wire))).isEqualTo(wire);
  }

  @ParameterizedTest
  @ValueSource(ints = {0x10000, 0x1_0181, Integer.MAX_VALUE, Integer.MIN_VALUE, -1})
  void idsAboveSixteenBitsAreRejected(int wire) {
    assertThatThrownBy(() -> CryptoProtoCodec.algId(wire))
        .isInstanceOf(MalformedCryptoMessageException.class);
    assertThatThrownBy(() -> CryptoProtoCodec.suiteId(wire))
        .isInstanceOf(MalformedCryptoMessageException.class);
    assertThatThrownBy(
            () -> CryptoProtoCodec.publicKey(TypedKey.newBuilder().setAlgId(wire).build()))
        .isInstanceOf(MalformedCryptoMessageException.class);
    assertThatThrownBy(() -> CryptoProtoCodec.fromProto(block(wire)))
        .isInstanceOf(MalformedCryptoMessageException.class);
  }

  /** Pins a limit of the check above: protobuf truncates before the codec sees the value. */
  @Test
  void anIdVarintLongerThanThirtyTwoBitsReadsAsItsLowBits() throws Exception {
    // 81 83 80 80 10 is the varint of 0x1_0000_0181.
    HexFormat hex = HexFormat.of();
    SignedKeyBundle signed =
        CryptoProtoCodec.parseSignedKeyBundle(hex.parseHex("120a0a080881838080101200"));
    KeyBundle bundle = CryptoProtoCodec.parseKeyBundle(hex.parseHex("388183808010"));

    assertThat(CryptoProtoCodec.fromProto(signed.getAnchorSigs()).algIds())
        .containsExactly(AlgId.of(0x0181));
    assertThat(CryptoProtoCodec.suiteId(bundle.getSuites(0))).isEqualTo(SuiteId.of(0x0181));
  }

  @Test
  void typedKeyRoundTrips() throws Exception {
    PublicKey key = new PublicKey(AlgId.of(0x0181), new byte[] {1, 2, 3});

    TypedKey proto = CryptoProtoCodec.toProto(key);

    assertThat(proto.getAlgId()).isEqualTo(0x0181);
    assertThat(CryptoProtoCodec.publicKey(proto)).isEqualTo(key);
  }

  @Test
  void signatureBlockRoundTrips() throws Exception {
    SignatureBlock proto = block(1, 0x8000, 0xFFFF);

    im.redpanda.crypto.SignatureBlock core = CryptoProtoCodec.fromProto(proto);

    assertThat(core.algIds()).containsExactly(AlgId.of(1), AlgId.of(0x8000), AlgId.of(0xFFFF));
    assertThat(CryptoProtoCodec.toProto(core)).isEqualTo(proto);
    assertThat(CryptoProtoCodec.fromProto(block()).entries()).isEmpty();
  }

  @Test
  void unsortedOrDuplicateSignatureBlocksAreRejected() {
    assertThatThrownBy(() -> CryptoProtoCodec.fromProto(block(2, 1)))
        .isInstanceOf(MalformedCryptoMessageException.class);
    assertThatThrownBy(() -> CryptoProtoCodec.fromProto(block(1, 1)))
        .isInstanceOf(MalformedCryptoMessageException.class);
  }

  @Test
  void bytesThatAreNoProtobufAreRejected() {
    byte[] truncated = {0x0A, 0x05, 1};

    assertThatThrownBy(() -> CryptoProtoCodec.parseKeyBundle(truncated))
        .isInstanceOf(MalformedCryptoMessageException.class);
    assertThatThrownBy(() -> CryptoProtoCodec.parseSignedKeyBundle(truncated))
        .isInstanceOf(MalformedCryptoMessageException.class);
  }

  @Test
  void anUnknownFieldOfAKeyBundleIsAcceptedAndKept() throws Exception {
    UnknownFieldSet field8 =
        UnknownFieldSet.newBuilder()
            .addField(
                8,
                UnknownFieldSet.Field.newBuilder()
                    .addLengthDelimited(ByteString.copyFromUtf8("later"))
                    .build())
            .build();
    byte[] newer = KeyBundle.newBuilder().setSeq(7).setUnknownFields(field8).build().toByteArray();

    KeyBundle parsed = CryptoProtoCodec.parseKeyBundle(newer);

    assertThat(parsed.getSeq()).isEqualTo(7);
    assertThat(parsed.getUnknownFields().hasField(8)).isTrue();
    assertThat(parsed.toByteArray()).isEqualTo(newer);
  }

  /** Field numbers and types are the wire format other implementations build against. */
  @Test
  void theSchemaIsPinned() {
    assertThat(fields(TypedKey.getDescriptor())).containsExactly("1 uint32 alg_id", "2 bytes key");
    assertThat(fields(KeyBundle.getDescriptor()))
        .containsExactly(
            "1 bytes identity_tlv",
            "2 bytes pow_nonce",
            "3 uint64 seq",
            "4 uint64 not_after",
            "5 repeated TypedKey sig_keys",
            "6 repeated TypedKey kem_keys",
            "7 repeated uint32 suites");
    assertThat(KeyBundle.getDescriptor().isReservedNumber(8)).isTrue();
    assertThat(fields(Signature.getDescriptor())).containsExactly("1 uint32 alg_id", "2 bytes sig");
    assertThat(fields(SignatureBlock.getDescriptor())).containsExactly("1 repeated Signature sigs");
    assertThat(fields(SignedKeyBundle.getDescriptor()))
        .containsExactly("1 bytes bundle", "2 SignatureBlock anchor_sigs");
  }

  private static List<String> fields(Descriptor message) {
    return message.getFields().stream()
        .map(
            field ->
                field.getNumber()
                    + (field.isRepeated() ? " repeated " : " ")
                    + (field.getType()
                            == com.google.protobuf.Descriptors.FieldDescriptor.Type.MESSAGE
                        ? field.getMessageType().getName()
                        : field.getType().name().toLowerCase(java.util.Locale.ROOT))
                    + " "
                    + field.getName())
        .toList();
  }

  private static SignatureBlock block(int... algIds) {
    SignatureBlock.Builder builder = SignatureBlock.newBuilder();
    for (int algId : algIds) {
      builder.addSigs(
          Signature.newBuilder().setAlgId(algId).setSig(ByteString.copyFromUtf8("s" + algId)));
    }
    return builder.build();
  }
}
