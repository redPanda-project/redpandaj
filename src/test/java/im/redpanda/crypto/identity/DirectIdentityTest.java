package im.redpanda.crypto.identity;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.ByteString;
import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.SignatureBlock;
import im.redpanda.crypto.proto.CryptoProtoCodec;
import im.redpanda.crypto.proto.TypedKey;
import im.redpanda.crypto.suite.Protocol24Suites;
import im.redpanda.crypto.suite.SuiteRegistry;
import java.nio.charset.StandardCharsets;
import java.security.InvalidKeyException;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import org.junit.jupiter.api.Test;

class DirectIdentityTest {

  private static final SuiteRegistry REGISTRY = Protocol24Suites.registry();
  private static final byte[] CONTEXT = bytes("dht record");
  private static final byte[] MESSAGE = bytes("message");

  // computed outside this code base from the seed of 32 bytes 0x07
  private static final String TLV =
      "02010020ea4a6c63e29c520abef5507b132ec5f9954776aebebe7b92421eea691446d22c";
  private static final String SIGNER_ID =
      "70d1dd302ac7f8ff22c538eed8f275ab2d89438c341ca673b0cd421ad478026c";
  private static final String SIGNATURE =
      "0ffb9368e41e1e24268a62fdedc472cf145597b7b949b541fb8cc505a18500798e780ad6dc70ee104068"
          + "d80347ed1182147abd5ee633e9b5e9c803030cc72500";

  private static final DirectSigner SIGNER = DirectSigner.fromSeed(REGISTRY, seed(7));

  @Test
  void aSeedGivesTheKnownTlvSignerIdAndSignature() {
    DirectIdentity identity = SIGNER.identity();
    assertThat(HexFormat.of().formatHex(identity.tlv())).isEqualTo(TLV);
    assertThat(HexFormat.of().formatHex(identity.signerId())).isEqualTo(SIGNER_ID);
    SignatureBlock block = SIGNER.sign(CONTEXT, MESSAGE);
    assertThat(block.entries()).hasSize(1);
    assertThat(HexFormat.of().formatHex(block.entries().get(0).signature())).isEqualTo(SIGNATURE);
    assertThat(identity.verify(CONTEXT, MESSAGE, block)).isTrue();
  }

  @Test
  void anIdentitySurvivesItsProtoKeys() throws Exception {
    DirectIdentity identity = SIGNER.identity();
    DirectIdentity read = DirectIdentity.fromProto(REGISTRY, identity.toProto());
    assertThat(read).isEqualTo(identity).hasSameHashCodeAs(identity);
    assertThat(read.tlv()).isEqualTo(identity.tlv());
    assertThat(read.signerId()).isEqualTo(identity.signerId()).hasSize(32);
  }

  @Test
  void anIdentitySurvivesItsTlv() throws Exception {
    byte[] tlv = SIGNER.identity().tlv();
    assertThat(DirectIdentity.fromTlv(REGISTRY, tlv)).isEqualTo(SIGNER.identity());
    for (byte[] bad :
        List.of(
            new byte[0], Arrays.copyOf(tlv, tlv.length - 1), Arrays.copyOf(tlv, tlv.length + 1))) {
      assertThatThrownBy(() -> DirectIdentity.fromTlv(REGISTRY, bad))
          .isInstanceOf(InvalidKeyException.class);
    }
  }

  @Test
  void theKeysAreThoseOfTheDirectIdentitySetOfTheRegistry() {
    assertThat(SIGNER.identity().toProto())
        .extracting(TypedKey::getAlgId)
        .containsExactlyElementsOf(
            Protocol24Suites.directIdentitySet().algIds().stream()
                .map(CryptoProtoCodec::wireValue)
                .toList());
  }

  @Test
  void generatedIdentitiesDiffer() {
    DirectSigner one = DirectSigner.generate(REGISTRY);
    DirectSigner two = DirectSigner.generate(REGISTRY);
    assertThat(one.identity()).isNotEqualTo(two.identity());
    assertThat(one.identity().verify(CONTEXT, MESSAGE, one.sign(CONTEXT, MESSAGE))).isTrue();
  }

  @Test
  void aSignatureCountsForItsContextMessageAndIdentityOnly() {
    DirectIdentity identity = SIGNER.identity();
    SignatureBlock block = SIGNER.sign(CONTEXT, MESSAGE);
    assertThat(identity.verify(bytes("mailbox fetch"), MESSAGE, block)).isFalse();
    assertThat(identity.verify(CONTEXT, bytes("massage"), block)).isFalse();
    assertThat(DirectSigner.fromSeed(REGISTRY, seed(8)).identity().verify(CONTEXT, MESSAGE, block))
        .isFalse();
    assertThat(identity.verify(CONTEXT, MESSAGE, new SignatureBlock(List.of()))).isFalse();
  }

  @Test
  void anythingButOneKeyOfEachAlgorithmOfTheSetIsRefused() {
    TypedKey key = SIGNER.identity().toProto().get(0);
    TypedKey other = DirectSigner.fromSeed(REGISTRY, seed(8)).identity().toProto().get(0);
    TypedKey mlDsa = CryptoProtoCodec.toProto(TestIdentity.SIG_KEYS.get(1));

    assertRefused(List.of());
    assertRefused(List.of(key, key));
    assertRefused(List.of(key, other));
    assertRefused(List.of(key, mlDsa));
    assertRefused(List.of(mlDsa, key));
    assertRefused(List.of(mlDsa));
    assertRefused(List.of(key.toBuilder().setAlgId(0x7777).build()));
    assertRefused(List.of(key.toBuilder().setAlgId(0x1_0201).build()));
  }

  @Test
  void aKeyThatItsAlgorithmDoesNotAcceptIsRefused() {
    TypedKey key = SIGNER.identity().toProto().get(0);
    byte[] notOnTheCurve = new byte[32];
    notOnTheCurve[0] = 2;

    assertRefused(List.of(key.toBuilder().setKey(key.getKey().substring(1)).build()));
    assertRefused(
        List.of(key.toBuilder().setKey(key.getKey().concat(ByteString.copyFromUtf8("x"))).build()));
    assertRefused(List.of(key.toBuilder().setKey(ByteString.copyFrom(notOnTheCurve)).build()));
  }

  @Test
  void publicKeysAreCheckedLikeProtoKeys() {
    PublicKey mlDsa = TestIdentity.SIG_KEYS.get(1);
    assertThatThrownBy(() -> DirectIdentity.of(REGISTRY, List.of(mlDsa)))
        .isInstanceOf(InvalidKeyException.class);
  }

  @Test
  void aSeedOfAnotherLengthIsRefused() {
    byte[] shortSeed = new byte[31];
    assertThatThrownBy(() -> DirectSigner.fromSeed(REGISTRY, shortSeed))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void theSignerPrintsNoPrivateKey() {
    assertThat(SIGNER).hasToString("DirectSigner[DirectIdentity[" + SIGNER_ID + "]]");
  }

  private static void assertRefused(List<TypedKey> keys) {
    assertThatThrownBy(() -> DirectIdentity.fromProto(REGISTRY, keys))
        .isInstanceOf(InvalidKeyException.class);
  }

  private static byte[] seed(int fill) {
    byte[] seed = new byte[DirectSigner.SEED_LENGTH];
    Arrays.fill(seed, (byte) fill);
    return seed;
  }

  private static byte[] bytes(String text) {
    return text.getBytes(StandardCharsets.US_ASCII);
  }
}
