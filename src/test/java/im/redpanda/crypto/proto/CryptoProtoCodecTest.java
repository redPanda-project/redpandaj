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
  void signedPolicyRoundTrips() throws Exception {
    CryptoPolicy policy =
        CryptoPolicy.newBuilder()
            .setRootProfile(1)
            .setEpoch(Long.MAX_VALUE)
            .setIssuedAt(1_800_000_000L)
            .addRules(
                SuiteRule.newBuilder()
                    .setSuiteId(0x0181)
                    .setState(SuiteState.SUNSET)
                    .setSunsetHint(1_900_000_000L))
            .addNodeSigSets(SigSet.newBuilder().addAlgIds(1).addAlgIds(0x0181))
            .build();
    im.redpanda.crypto.SignatureBlock rootSigs = CryptoProtoCodec.fromProto(block(1, 0xFFFF));
    SignedPolicy signed =
        SignedPolicy.newBuilder()
            .setPolicy(policy.toByteString())
            .addAllRootSigs(CryptoProtoCodec.signatures(rootSigs))
            .build();

    SignedPolicy parsed = CryptoProtoCodec.parseSignedPolicy(signed.toByteArray());

    assertThat(parsed).isEqualTo(signed);
    assertThat(CryptoProtoCodec.parseCryptoPolicy(parsed.getPolicy().toByteArray()))
        .isEqualTo(policy);
    assertThat(CryptoProtoCodec.signatureBlock(parsed.getRootSigsList())).isEqualTo(rootSigs);
  }

  @Test
  void rootSignaturesWithAWideIdOrOutOfOrderAreRejected() {
    for (int[] algIds : new int[][] {{0x10000}, {1, -1}, {2, 1}, {1, 1}}) {
      assertThatThrownBy(() -> CryptoProtoCodec.signatureBlock(block(algIds).getSigsList()))
          .isInstanceOf(MalformedCryptoMessageException.class);
    }
  }

  @Test
  void anUnknownSuiteStateKeepsItsNumber() throws Exception {
    // field 4 (rules), 2 bytes: field 2 (state) = 9
    byte[] newer = HexFormat.of().parseHex("22021009");

    SuiteRule rule = CryptoProtoCodec.parseCryptoPolicy(newer).getRules(0);

    assertThat(rule.getState()).isEqualTo(SuiteState.UNRECOGNIZED);
    assertThat(rule.getStateValue()).isEqualTo(9);
  }

  @Test
  void handWrittenPolicyBytesReadIntoTheirFields() throws Exception {
    HexFormat hex = HexFormat.of();

    CryptoPolicy policy =
        CryptoProtoCodec.parseCryptoPolicy(
            hex.parseHex("080110021803" + "2206080410021805" + "2a030a0106"));
    SignedPolicy signed =
        CryptoProtoCodec.parseSignedPolicy(hex.parseHex("0a0107" + "12050801120108"));

    assertThat(policy)
        .isEqualTo(
            CryptoPolicy.newBuilder()
                .setRootProfile(1)
                .setEpoch(2)
                .setIssuedAt(3)
                .addRules(
                    SuiteRule.newBuilder()
                        .setSuiteId(4)
                        .setState(SuiteState.PREFERRED)
                        .setSunsetHint(5))
                .addNodeSigSets(SigSet.newBuilder().addAlgIds(6))
                .build());
    assertThat(signed.getPolicy()).isEqualTo(ByteString.copyFrom(new byte[] {7}));
    assertThat(signed.getRootSigsList())
        .containsExactly(
            Signature.newBuilder().setAlgId(1).setSig(ByteString.copyFrom(new byte[] {8})).build());
  }

  @Test
  void bytesThatAreNoProtobufAreRejected() {
    byte[] truncated = {0x0A, 0x05, 1};

    assertThatThrownBy(() -> CryptoProtoCodec.parseKeyBundle(truncated))
        .isInstanceOf(MalformedCryptoMessageException.class);
    assertThatThrownBy(() -> CryptoProtoCodec.parseSignedKeyBundle(truncated))
        .isInstanceOf(MalformedCryptoMessageException.class);
    assertThatThrownBy(() -> CryptoProtoCodec.parseCryptoPolicy(truncated))
        .isInstanceOf(MalformedCryptoMessageException.class);
    assertThatThrownBy(() -> CryptoProtoCodec.parseSignedPolicy(truncated))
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
            "7 repeated uint32 suites packed");
    assertThat(KeyBundle.getDescriptor().isReservedNumber(8)).isTrue();
    assertThat(fields(Signature.getDescriptor())).containsExactly("1 uint32 alg_id", "2 bytes sig");
    assertThat(fields(SignatureBlock.getDescriptor())).containsExactly("1 repeated Signature sigs");
    assertThat(fields(SignedKeyBundle.getDescriptor()))
        .containsExactly("1 bytes bundle", "2 SignatureBlock anchor_sigs");
    assertThat(SuiteState.getDescriptor().getValues())
        .map(value -> value.getNumber() + " " + value.getName())
        .containsExactly("0 EXPERIMENTAL", "1 ACTIVE", "2 PREFERRED", "3 SUNSET", "4 FORBIDDEN");
    assertThat(fields(SuiteRule.getDescriptor()))
        .containsExactly("1 uint32 suite_id", "2 enum SuiteState state", "3 uint64 sunset_hint");
    assertThat(fields(SigSet.getDescriptor())).containsExactly("1 repeated uint32 alg_ids packed");
    assertThat(fields(CryptoPolicy.getDescriptor()))
        .containsExactly(
            "1 uint32 root_profile",
            "2 uint64 epoch",
            "3 uint64 issued_at",
            "4 repeated SuiteRule rules",
            "5 repeated SigSet node_sig_sets");
    assertThat(fields(SignedPolicy.getDescriptor()))
        .containsExactly("1 bytes policy", "2 repeated Signature root_sigs");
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
                    + (field.getType() == com.google.protobuf.Descriptors.FieldDescriptor.Type.ENUM
                        ? " " + field.getEnumType().getName()
                        : "")
                    + " "
                    + field.getName()
                    + (field.isPacked() ? " packed" : ""))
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

  @Test
  void aPolicyAnnounceNeedsAnEpochOfAtLeastOne() throws Exception {
    for (long epoch : new long[] {0, -1}) {
      byte[] bytes = PolicyAnnounce.newBuilder().setEpoch(epoch).build().toByteArray();
      assertThatThrownBy(() -> CryptoProtoCodec.parsePolicyAnnounce(bytes))
          .isInstanceOf(MalformedCryptoMessageException.class);
    }
    byte[] first = PolicyAnnounce.newBuilder().setEpoch(1).build().toByteArray();
    assertThat(CryptoProtoCodec.parsePolicyAnnounce(first).getEpoch()).isEqualTo(1);
  }

  @Test
  void aBundleRequestAndItsAnswerNeedAFingerprintOf32Bytes() throws Exception {
    for (int length : new int[] {0, 31, 33}) {
      ByteString wrong = ByteString.copyFrom(new byte[length]);
      byte[] request = KeyBundleRequest.newBuilder().setFingerprint(wrong).build().toByteArray();
      byte[] answer = KeyBundleAnswer.newBuilder().setFingerprint(wrong).build().toByteArray();
      assertThatThrownBy(() -> CryptoProtoCodec.parseKeyBundleRequest(request))
          .isInstanceOf(MalformedCryptoMessageException.class);
      assertThatThrownBy(() -> CryptoProtoCodec.parseKeyBundleAnswer(answer))
          .isInstanceOf(MalformedCryptoMessageException.class);
    }
    ByteString right = ByteString.copyFrom(new byte[32]);
    CryptoProtoCodec.parseKeyBundleRequest(
        KeyBundleRequest.newBuilder().setFingerprint(right).build().toByteArray());
    CryptoProtoCodec.parseKeyBundleAnswer(
        KeyBundleAnswer.newBuilder().setFingerprint(right).build().toByteArray());
  }
}
