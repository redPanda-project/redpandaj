package im.redpanda.crypto.identity;

import static im.redpanda.crypto.identity.TestIdentity.ANCHOR;
import static im.redpanda.crypto.identity.TestIdentity.HOP_KEY;
import static im.redpanda.crypto.identity.TestIdentity.REGISTRY;
import static im.redpanda.crypto.identity.TestIdentity.SIG_KEYS;
import static im.redpanda.crypto.identity.TestIdentity.SUITES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.ByteString;
import im.redpanda.crypto.SignatureBlock;
import im.redpanda.crypto.identity.BundleException.Reason;
import im.redpanda.crypto.proto.CryptoProtoCodec;
import im.redpanda.crypto.proto.KeyBundle;
import im.redpanda.crypto.proto.TypedKey;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;

class BundleContentTest {

  private static final byte[] NONCE = {1, 2, 3, 4, 5, 6, 7, 8};

  private static final BundleContent BUNDLE =
      BundleContent.encode(
          REGISTRY, ANCHOR, NONCE, 7, 1_800_000_000L, SIG_KEYS, List.of(HOP_KEY), SUITES);

  @Test
  void roundTrip() throws Exception {
    BundleContent decoded = BundleContent.decode(REGISTRY, BUNDLE.bytes());

    assertThat(decoded.bytes()).isEqualTo(BUNDLE.bytes());
    assertThat(decoded.anchor().fingerprint()).isEqualTo(ANCHOR.fingerprint());
    assertThat(decoded.powNonce()).isEqualTo(NONCE);
    assertThat(decoded.seq()).isEqualTo(7);
    assertThat(decoded.notAfter()).isEqualTo(1_800_000_000L);
    assertThat(decoded.sigKeys()).isEqualTo(SIG_KEYS);
    assertThat(decoded.kemKeys()).containsExactly(HOP_KEY);
    assertThat(decoded.suites()).isEqualTo(SUITES);
  }

  @Test
  void theEncoderSortsKeysAndRefusesWhatNoReceiverDecodes() {
    BundleContent reversed =
        BundleContent.encode(
            REGISTRY,
            ANCHOR,
            NONCE,
            7,
            1_800_000_000L,
            List.of(SIG_KEYS.get(1), SIG_KEYS.get(0)),
            List.of(HOP_KEY),
            SUITES);

    assertThat(reversed.bytes()).isEqualTo(BUNDLE.bytes());
    assertThatThrownBy(
            () ->
                BundleContent.encode(
                    REGISTRY, ANCHOR, NONCE, 0, 1, SIG_KEYS, List.of(HOP_KEY), SUITES))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void unknownKemKeysSuitesAndFieldsAreTolerated() throws Exception {
    byte[] bytes =
        edited(
            b ->
                b.addKemKeys(typedKey(0x7001, new byte[] {1}))
                    .addSuites(0x02EE)
                    .setUnknownFields(
                        com.google.protobuf.UnknownFieldSet.newBuilder()
                            .addField(
                                8,
                                com.google.protobuf.UnknownFieldSet.Field.newBuilder()
                                    .addVarint(1)
                                    .build())
                            .build()));

    BundleContent decoded = BundleContent.decode(REGISTRY, bytes);

    assertThat(decoded.kemKeys()).containsExactly(HOP_KEY);
    assertThat(decoded.suites()).hasSize(2);
    assertThat(decoded.bytes()).isEqualTo(bytes);
  }

  @Test
  void aBundleWithoutKemKeysDecodes() throws Exception {
    byte[] bytes = edited(KeyBundle.Builder::clearKemKeys);

    assertThat(BundleContent.decode(REGISTRY, bytes).kemKeys()).isEmpty();
  }

  @Test
  void sizeAndEncoding() {
    assertRejected(new byte[57345], Reason.TOO_LARGE);
    assertRejected(new byte[] {(byte) 0xFF}, Reason.MALFORMED);
    assertRejected(new byte[0], Reason.ANCHOR_SET);
  }

  @Test
  void theAnchorRulesApply() {
    assertRejected(
        b -> b.setIdentityTlv(b.getIdentityTlv().substring(0, 10)), Reason.ANCHOR_MALFORMED);
  }

  @Test
  void nonceSeqAndNotAfter() {
    assertRejected(b -> b.setPowNonce(ByteString.copyFrom(new byte[7])), Reason.POW_NONCE);
    assertRejected(b -> b.setPowNonce(ByteString.copyFrom(new byte[9])), Reason.POW_NONCE);
    assertRejected(b -> b.setSeq(0), Reason.SEQ);
    assertRejected(b -> b.setSeq(Long.MIN_VALUE), Reason.SEQ);
    assertRejected(b -> b.setNotAfter(0), Reason.NOT_AFTER);
    assertRejected(b -> b.setNotAfter(-1), Reason.NOT_AFTER);
  }

  @Test
  void sigKeys() {
    TypedKey ed = CryptoProtoCodec.toProto(SIG_KEYS.get(0));
    TypedKey mlDsa = CryptoProtoCodec.toProto(SIG_KEYS.get(1));

    assertRejected(KeyBundle.Builder::clearSigKeys, Reason.SIG_KEY_COUNT);
    assertRejected(
        b -> {
          for (int i = 0; i < 7; i++) {
            b.addSigKeys(ed);
          }
        },
        Reason.SIG_KEY_COUNT);
    assertRejected(b -> b.addSigKeys(mlDsa), Reason.SIG_KEY_ORDER);
    assertRejected(b -> b.setSigKeys(0, mlDsa).setSigKeys(1, ed), Reason.SIG_KEY_ORDER);
    assertRejected(
        b -> b.addSigKeys(typedKey(0x7001, new byte[32])), Reason.SIG_KEY_UNKNOWN_ALGORITHM);
    assertRejected(b -> b.setSigKeys(0, typedKey(0x0201, new byte[33])), Reason.SIG_KEY);
    byte[] notAPoint = new byte[32];
    Arrays.fill(notAPoint, (byte) 0xFF);
    assertRejected(b -> b.setSigKeys(0, typedKey(0x0201, notAPoint)), Reason.SIG_KEY);
    assertRejected(b -> b.setSigKeys(0, typedKey(0x1_0201, new byte[32])), Reason.MALFORMED);
  }

  @Test
  void kemKeys() {
    TypedKey hop = CryptoProtoCodec.toProto(HOP_KEY);

    assertRejected(b -> b.addKemKeys(hop), Reason.KEM_KEY_ORDER);
    assertRejected(b -> b.addKemKeys(typedKey(0x0100, new byte[1])), Reason.KEM_KEY_ORDER);
    assertRejected(b -> b.addKemKeys(typedKey(0x7001, new byte[0])), Reason.KEM_KEY);
    assertRejected(b -> b.setKemKeys(0, typedKey(0x0181, new byte[31])), Reason.KEM_KEY);
    assertRejected(b -> b.addKemKeys(typedKey(-1, new byte[1])), Reason.MALFORMED);
    assertRejected(
        b -> {
          for (int i = 0; i < 8; i++) {
            b.addKemKeys(typedKey(0x7001 + i, new byte[1]));
          }
        },
        Reason.KEM_KEY_COUNT);
  }

  @Test
  void suites() {
    assertRejected(b -> b.addSuites(b.getSuites(0)), Reason.SUITE_DUPLICATE);
    assertRejected(b -> b.addSuites(0x1_0000), Reason.MALFORMED);
    assertRejected(
        b -> {
          for (int i = 0; i < 16; i++) {
            b.addSuites(0x0300 + i);
          }
        },
        Reason.SUITE_COUNT);
  }

  @Test
  void theSignedEnvelopeRoundTripsAndRejectsBadInput() throws Exception {
    SignatureBlock block =
        new SignatureBlock(List.of(new SignatureBlock.Entry(SIG_KEYS.get(0).algId(), NONCE)));

    SignedBundle decoded =
        SignedBundle.decode(REGISTRY, SignedBundle.encode(BUNDLE.bytes(), block));

    assertThat(decoded.bundle()).isEqualTo(BUNDLE.bytes());
    assertThat(decoded.anchorSigs()).isEqualTo(block);
    assertSignedRejected(new byte[57345], Reason.TOO_LARGE);
    assertSignedRejected(new byte[] {(byte) 0xFF}, Reason.MALFORMED);
    // two entries for one algorithm
    byte[] once = SignedBundle.encode(new byte[0], block);
    byte[] twice = Arrays.copyOf(once, once.length * 2);
    System.arraycopy(once, 0, twice, once.length, once.length);
    assertSignedRejected(twice, Reason.MALFORMED);
  }

  @Test
  void everyPrefixDecodesOrIsRejected() {
    byte[] bytes = BUNDLE.bytes();
    for (int length = 0; length < bytes.length; length++) {
      decodeOrReject(Arrays.copyOf(bytes, length));
    }
  }

  @Test
  void everySingleByteChangeDecodesOrIsRejected() {
    Random random = new Random(218);
    byte[] bytes = BUNDLE.bytes();
    for (int i = 0; i < 5000; i++) {
      byte[] changed = bytes.clone();
      // half of the changes hit the short fields at the end
      int position =
          i % 2 == 0 ? random.nextInt(changed.length) : changed.length - 1 - random.nextInt(64);
      changed[position] ^= (byte) (1 + random.nextInt(255));
      decodeOrReject(changed);
    }
  }

  /** Anything but {@link BundleException} fails the test. */
  private static void decodeOrReject(byte[] bytes) {
    try {
      BundleContent.decode(REGISTRY, bytes);
    } catch (BundleException expected) {
      assertThat(expected.reason()).isNotNull();
    }
  }

  private static TypedKey typedKey(int algId, byte[] key) {
    return TypedKey.newBuilder().setAlgId(algId).setKey(ByteString.copyFrom(key)).build();
  }

  private static byte[] edited(Consumer<KeyBundle.Builder> edit) throws Exception {
    KeyBundle.Builder builder = CryptoProtoCodec.parseKeyBundle(BUNDLE.bytes()).toBuilder();
    edit.accept(builder);
    return builder.build().toByteArray();
  }

  private static void assertRejected(Consumer<KeyBundle.Builder> edit, Reason reason) {
    try {
      assertRejected(edited(edit), reason);
    } catch (Exception e) {
      throw new AssertionError(e);
    }
  }

  private static void assertRejected(byte[] bytes, Reason reason) {
    assertThatThrownBy(() -> BundleContent.decode(REGISTRY, bytes))
        .isInstanceOfSatisfying(
            BundleException.class, e -> assertThat(e.reason()).isEqualTo(reason));
  }

  private static void assertSignedRejected(byte[] wire, Reason reason) {
    assertThatThrownBy(() -> SignedBundle.decode(REGISTRY, wire))
        .isInstanceOfSatisfying(
            BundleException.class, e -> assertThat(e.reason()).isEqualTo(reason));
  }
}
