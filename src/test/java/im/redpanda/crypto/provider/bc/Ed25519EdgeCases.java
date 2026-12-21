package im.redpanda.crypto.provider.bc;

import java.math.BigInteger;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Edge-case inputs for Ed25519 (RFC 8032) that implementations are known to disagree on: public
 * keys of small order, non-canonical encodings, and signatures with a scalar outside {@code [0,
 * L)}. Shared by the adapter test and {@code NodeIdApiContractTest} (which is why it is public), so
 * that both pin the same accept/reject decisions.
 */
public final class Ed25519EdgeCases {

  private Ed25519EdgeCases() {}

  /** The order of the base point: 2^252 + 27742317777372353535851937790883648493. */
  static final BigInteger GROUP_ORDER =
      BigInteger.ONE.shiftLeft(252).add(new BigInteger("27742317777372353535851937790883648493"));

  /** 32-byte public key encodings (y little-endian, top bit = sign of x), by description. */
  public static final Map<String, String> PUBLIC_KEYS = Collections.unmodifiableMap(publicKeys());

  private static Map<String, String> publicKeys() {
    Map<String, String> keys = new LinkedHashMap<>();
    keys.put(
        "neutral element (y = 1, order 1)",
        "0100000000000000000000000000000000000000000000000000000000000000");
    keys.put(
        "neutral element with the sign bit set (-0)",
        "0100000000000000000000000000000000000000000000000000000000000080");
    keys.put(
        "order 2 (y = -1)", "ecffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f");
    keys.put(
        "order 2 with the sign bit set (-0)",
        "ecffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff");
    keys.put("order 4 (y = 0)", "0000000000000000000000000000000000000000000000000000000000000000");
    keys.put(
        "order 4 (y = 0, the other x)",
        "0000000000000000000000000000000000000000000000000000000000000080");
    keys.put("order 8", "26e8958fc2b227b045c3f489f2ef98f0d5dfac05d3c63339b13802886d53fc05");
    keys.put(
        "order 8 (the other one)",
        "c7176a703d4dd84fba3c0b760d10670f2a2053fa2c39ccc64ec7fd7792ac037a");
    keys.put(
        "y = p (non-canonical 0)",
        "edffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f");
    keys.put(
        "y = p + 1 (non-canonical 1)",
        "eeffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f");
    keys.put(
        "y = 2^255 - 1 (non-canonical 18)",
        "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f");
    return keys;
  }

  /**
   * The same signature with {@code S + L} in place of {@code S} — the malleable twin that satisfies
   * the same verification equation. {@code S + L} always fits into the 32 bytes.
   */
  public static byte[] withScalarPlusGroupOrder(byte[] signature) {
    byte[] bigEndian = new byte[32];
    for (int i = 0; i < 32; i++) {
      bigEndian[i] = signature[63 - i];
    }
    byte[] sum = new BigInteger(1, bigEndian).add(GROUP_ORDER).toByteArray();
    byte[] twin = signature.clone();
    for (int i = 0; i < 32; i++) {
      twin[32 + i] = i < sum.length ? sum[sum.length - 1 - i] : 0;
    }
    return twin;
  }
}
