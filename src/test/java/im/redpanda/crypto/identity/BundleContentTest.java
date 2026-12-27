package im.redpanda.crypto.identity;

import static im.redpanda.crypto.identity.TestIdentity.ANCHOR;
import static im.redpanda.crypto.identity.TestIdentity.HOP_KEY;
import static im.redpanda.crypto.identity.TestIdentity.REGISTRY;
import static im.redpanda.crypto.identity.TestIdentity.SIG_KEYS;
import static im.redpanda.crypto.identity.TestIdentity.SUITES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.ByteString;
import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.SignatureBlock;
import im.redpanda.crypto.identity.BundleException.Reason;
import im.redpanda.crypto.proto.CryptoProtoCodec;
import im.redpanda.crypto.proto.KeyBundle;
import im.redpanda.crypto.proto.TypedKey;
import im.redpanda.crypto.suite.BundleLimits;
import im.redpanda.crypto.suite.SuiteRegistry;
import java.io.ByteArrayOutputStream;
import java.util.Arrays;
import java.util.HexFormat;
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
        SignedBundle.decode(REGISTRY, SignedBundle.encode(REGISTRY, BUNDLE.bytes(), block));

    assertThat(decoded.bundle()).isEqualTo(BUNDLE.bytes());
    assertThat(decoded.anchorSigs()).isEqualTo(block);
    assertSignedRejected(new byte[57345], Reason.TOO_LARGE);
    assertSignedRejected(new byte[] {(byte) 0xFF}, Reason.MALFORMED);
    // two entries for one algorithm
    byte[] once = SignedBundle.encode(REGISTRY, new byte[0], block);
    byte[] twice = Arrays.copyOf(once, once.length * 2);
    System.arraycopy(once, 0, twice, once.length, once.length);
    assertSignedRejected(twice, Reason.MALFORMED);
  }

  @Test
  void bothDecodersKeepTheBytesAsDeliveredNotAsTheyWouldEncodeThem() throws Exception {
    // an unknown field 15 in front, then seq again, as 9 in an overlong varint
    byte[] bytes = concat(hex("7801"), BUNDLE.bytes(), hex("188900"));

    BundleContent decoded = BundleContent.decode(REGISTRY, bytes);

    assertThat(decoded.seq()).isEqualTo(9);
    assertThat(decoded.bytes()).isEqualTo(bytes);
    assertThat(CryptoProtoCodec.parseKeyBundle(bytes).toByteArray()).isNotEqualTo(bytes);

    // the envelope: empty anchor_sigs first, then the bundle
    byte[] wire =
        concat(hex("1200"), lengthDelimited(1, bytes), hex("7801")); // and an unknown field

    assertThat(SignedBundle.decode(REGISTRY, wire).bundle()).isEqualTo(bytes);
  }

  @Test
  void theLimitsThemselvesAreStillAccepted() throws Exception {
    BundleContent full =
        BundleContent.decode(
            REGISTRY,
            edited(
                b -> {
                  for (int i = 0; i < 7; i++) {
                    b.addKemKeys(typedKey(0x7001 + i, new byte[1]));
                  }
                  for (int i = 0; i < 15; i++) {
                    b.addSuites(0x0300 + i);
                  }
                }));
    assertThat(full.suites()).hasSize(16);

    assertThat(BundleContent.decode(withMaxSigKeys(2), BUNDLE.bytes()).sigKeys()).hasSize(2);
    assertThatThrownBy(() -> BundleContent.decode(withMaxSigKeys(1), BUNDLE.bytes()))
        .isInstanceOfSatisfying(
            BundleException.class, e -> assertThat(e.reason()).isEqualTo(Reason.SIG_KEY_COUNT));

    // an unknown field 15 that fills the bundle up to the largest size
    int padding = 57344 - BUNDLE.bytes().length - 4;
    byte[] largest = concat(BUNDLE.bytes(), lengthDelimited(15, new byte[padding]));
    assertThat(largest).hasSize(57344);
    assertThat(BundleContent.decode(REGISTRY, largest).bytes()).hasSize(57344);
    byte[] envelope = lengthDelimited(1, new byte[57340]);
    assertThat(envelope).hasSize(57344);
    assertThat(SignedBundle.decode(REGISTRY, envelope).bundle()).hasSize(57340);
  }

  @Test
  void theEnvelopeTakesNoMoreSignaturesThanTheLimit() throws Exception {
    assertThat(SignedBundle.decode(REGISTRY, envelopeWithSignatures(8)).anchorSigs().entries())
        .hasSize(8);
    assertSignedRejected(envelopeWithSignatures(9), Reason.ANCHOR_SIG_COUNT);
    // counted before an entry is looked at: these are all out of order
    byte[] empty = new byte[2 * 28_000];
    for (int i = 0; i < empty.length; i += 2) {
      empty[i] = 0x0A;
    }
    assertSignedRejected(lengthDelimited(2, empty), Reason.ANCHOR_SIG_COUNT);
  }

  @Test
  void theEncodersRefuseWhatTheDecodersReject() {
    PublicKey unknown = new PublicKey(SIG_KEYS.get(0).algId(), new byte[32]);
    assertThatThrownBy(
            () ->
                BundleContent.encode(
                    REGISTRY, ANCHOR, NONCE, 7, 1, SIG_KEYS, List.of(HOP_KEY, unknown), SUITES))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("unknown algorithm");
    SignatureBlock block =
        new SignatureBlock(List.of(new SignatureBlock.Entry(SIG_KEYS.get(0).algId(), NONCE)));
    // the bundle alone fits, the envelope around it does not
    assertThatThrownBy(() -> SignedBundle.encode(REGISTRY, new byte[57340], block))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining(Reason.TOO_LARGE.name());
  }

  @Test
  void kemKeysAreOrderedByTheUnsignedId() throws Exception {
    byte[] ascending = edited(b -> b.addKemKeys(typedKey(0x8001, new byte[1])));

    assertThat(BundleContent.decode(REGISTRY, ascending).kemKeys()).containsExactly(HOP_KEY);
    assertRejected(b -> b.addKemKeys(0, typedKey(0x8001, new byte[1])), Reason.KEM_KEY_ORDER);
  }

  @Test
  void neitherTheInputNorAReturnedArrayChangesTheDecodedValues() throws Exception {
    byte[] input = BUNDLE.bytes();
    BundleContent content = BundleContent.decode(REGISTRY, input);
    SignatureBlock block = new SignatureBlock(List.of());
    byte[] wire = SignedBundle.encode(REGISTRY, input, block);
    SignedBundle signed = SignedBundle.decode(REGISTRY, wire);
    byte[] tlvInput = ANCHOR.tlv();
    IdentityAnchor anchor = IdentityAnchor.decode(REGISTRY, tlvInput);

    Arrays.fill(input, (byte) 0);
    Arrays.fill(wire, (byte) 0);
    Arrays.fill(tlvInput, (byte) 0);
    content.bytes()[0]++;
    content.powNonce()[0]++;
    signed.bundle()[0]++;
    anchor.tlv()[0]++;

    assertThat(content.bytes()).isEqualTo(BUNDLE.bytes());
    assertThat(content.powNonce()).isEqualTo(NONCE);
    assertThat(signed.bundle()).isEqualTo(BUNDLE.bytes());
    assertThat(anchor.tlv()).isEqualTo(ANCHOR.tlv());
  }

  @Test
  void theKeyAndSuiteListsCannotBeChanged() throws Exception {
    BundleContent content = BundleContent.decode(REGISTRY, BUNDLE.bytes());

    assertThatThrownBy(() -> content.sigKeys().clear())
        .isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(() -> content.kemKeys().clear())
        .isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(() -> content.suites().clear())
        .isInstanceOf(UnsupportedOperationException.class);
  }

  private static SuiteRegistry withMaxSigKeys(int maxSigKeys) {
    BundleLimits l = REGISTRY.bundleLimits();
    return SuiteRegistry.builder()
        .from(REGISTRY)
        .bundleLimits(
            new BundleLimits(
                l.maxSignedBundleBytes(),
                l.maxLifetimeSeconds(),
                l.notAfterToleranceSeconds(),
                l.renewAfterSeconds(),
                l.powNonceLength(),
                l.powLeadingZeroBits(),
                l.maxKemKeys(),
                maxSigKeys,
                l.maxAnchorSigs(),
                l.maxSuites(),
                l.bundleCacheEntries(),
                l.tombstoneEntries(),
                l.negativeCacheEntries(),
                l.negativeCacheSeconds()))
        .build();
  }

  private static byte[] envelopeWithSignatures(int count) {
    im.redpanda.crypto.proto.SignatureBlock.Builder sigs =
        im.redpanda.crypto.proto.SignatureBlock.newBuilder();
    for (int i = 0; i < count; i++) {
      sigs.addSigs(
          im.redpanda.crypto.proto.Signature.newBuilder()
              .setAlgId(0x7001 + i)
              .setSig(ByteString.copyFrom(new byte[1])));
    }
    return im.redpanda.crypto.proto.SignedKeyBundle.newBuilder()
        .setAnchorSigs(sigs)
        .build()
        .toByteArray();
  }

  private static byte[] hex(String hex) {
    return HexFormat.of().parseHex(hex);
  }

  /** A protobuf field of wire type 2, written by hand so that it can stand anywhere. */
  private static byte[] lengthDelimited(int field, byte[] value) {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    out.write(field << 3 | 2);
    int length = value.length;
    while (length >= 0x80) {
      out.write(length & 0x7F | 0x80);
      length >>>= 7;
    }
    out.write(length);
    out.writeBytes(value);
    return out.toByteArray();
  }

  private static byte[] concat(byte[]... parts) {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    for (byte[] part : parts) {
      out.writeBytes(part);
    }
    return out.toByteArray();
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
