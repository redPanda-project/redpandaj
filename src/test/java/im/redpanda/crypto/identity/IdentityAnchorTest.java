package im.redpanda.crypto.identity;

import static im.redpanda.crypto.identity.TestIdentity.ANCHOR;
import static im.redpanda.crypto.identity.TestIdentity.ANCHOR_KEYS;
import static im.redpanda.crypto.identity.TestIdentity.REGISTRY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.identity.BundleException.Reason;
import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import org.junit.jupiter.api.Test;

class IdentityAnchorTest {

  /** SHA-256("rp-identity-v1" || identity_tlv) of the test anchor, computed with Python hashlib. */
  private static final String FINGERPRINT =
      "4d5dd3314e85ba7eb5a941598c27dff718c3079006a93e9e33e087fc9fb51802";

  @Test
  void theTlvListsTheKeysAscendingAndTheFingerprintHashesIt() throws Exception {
    byte[] expected =
        tlv(
            entry(0x0201, ANCHOR_KEYS.get(0).bytes()),
            entry(0x0203, ANCHOR_KEYS.get(1).bytes()),
            entry(0x0210, ANCHOR_KEYS.get(2).bytes()));

    assertThat(ANCHOR.tlv()).hasSize(2700).isEqualTo(expected);
    assertThat(ANCHOR.fingerprint().bytes()).isEqualTo(HexFormat.of().parseHex(FINGERPRINT));
    assertThat(ANCHOR.fingerprint()).hasToString(FINGERPRINT.substring(0, 16));

    IdentityAnchor decoded = IdentityAnchor.decode(REGISTRY, expected);
    assertThat(decoded.keys()).isEqualTo(ANCHOR_KEYS);
    assertThat(decoded.fingerprint()).isEqualTo(ANCHOR.fingerprint());
    assertThat(decoded.signatureSet().name()).isEqualTo("anchor-node-v1");
  }

  @Test
  void theKeysMayBeGivenInAnyOrder() {
    List<PublicKey> reversed = List.of(ANCHOR_KEYS.get(2), ANCHOR_KEYS.get(1), ANCHOR_KEYS.get(0));

    assertThat(IdentityAnchor.of(REGISTRY, reversed).tlv()).isEqualTo(ANCHOR.tlv());
  }

  @Test
  void ofRefusesAnIncompleteSet() {
    List<PublicKey> two = ANCHOR_KEYS.subList(0, 2);

    assertThatThrownBy(() -> IdentityAnchor.of(REGISTRY, two))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void brokenFramingIsRejected() {
    byte[] tlv = ANCHOR.tlv();

    assertRejected(Arrays.copyOf(tlv, tlv.length - 1), Reason.ANCHOR_MALFORMED);
    assertRejected(Arrays.copyOf(tlv, tlv.length + 1), Reason.ANCHOR_MALFORMED);
    assertRejected(Arrays.copyOf(tlv, tlv.length + 3), Reason.ANCHOR_MALFORMED);
    assertRejected(new byte[60000], Reason.TOO_LARGE);
  }

  @Test
  void oneKeyPerAlgorithmInAscendingOrder() {
    byte[] ed = entry(0x0201, ANCHOR_KEYS.get(0).bytes());
    byte[] mlDsa = entry(0x0203, ANCHOR_KEYS.get(1).bytes());

    assertRejected(tlv(ed, ed), Reason.ANCHOR_ORDER);
    assertRejected(tlv(mlDsa, ed), Reason.ANCHOR_ORDER);
  }

  @Test
  void onlyAlgorithmsOfTheRegistry() {
    assertRejected(entry(0x0999, new byte[32]), Reason.ANCHOR_UNKNOWN_ALGORITHM);
    // known to the registry, but not as a signature algorithm
    assertRejected(entry(0x0181, new byte[32]), Reason.ANCHOR_UNKNOWN_ALGORITHM);
  }

  @Test
  void onlyACompleteAnchorSet() {
    byte[] ed = entry(0x0201, ANCHOR_KEYS.get(0).bytes());
    byte[] mlDsa = entry(0x0203, ANCHOR_KEYS.get(1).bytes());

    assertRejected(new byte[0], Reason.ANCHOR_SET);
    assertRejected(ed, Reason.ANCHOR_SET);
    assertRejected(tlv(ed, mlDsa), Reason.ANCHOR_SET);
  }

  @Test
  void everyKeyHasItsExactLengthAndIsAcceptedByItsPort() {
    byte[] mlDsa = entry(0x0203, ANCHOR_KEYS.get(1).bytes());
    byte[] slhDsa = entry(0x0210, ANCHOR_KEYS.get(2).bytes());
    byte[] notAPoint = new byte[32];
    Arrays.fill(notAPoint, (byte) 0xFF);

    assertRejected(tlv(entry(0x0201, new byte[31]), mlDsa, slhDsa), Reason.ANCHOR_KEY);
    assertRejected(tlv(entry(0x0201, notAPoint), mlDsa, slhDsa), Reason.ANCHOR_KEY);
  }

  private static void assertRejected(byte[] tlv, Reason reason) {
    assertThatThrownBy(() -> IdentityAnchor.decode(REGISTRY, tlv))
        .isInstanceOfSatisfying(
            BundleException.class, e -> assertThat(e.reason()).isEqualTo(reason));
  }

  private static byte[] entry(int algId, byte[] key) {
    return ByteBuffer.allocate(4 + key.length)
        .putShort((short) algId)
        .putShort((short) key.length)
        .put(key)
        .array();
  }

  private static byte[] tlv(byte[]... entries) {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    for (byte[] entry : entries) {
      out.writeBytes(entry);
    }
    return out.toByteArray();
  }
}
