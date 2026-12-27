package im.redpanda.crypto;

/**
 * The protocol layer a suite belongs to (SPEC-crypto-agility §1). The high byte of a {@link
 * SuiteId} names the layer.
 */
public enum Layer {
  /** Transport: the link between two nodes. */
  LINK(0x01),
  /** Garlic layers. */
  ONION(0x02),
  /** 1:1 ratchet and groups. */
  E2E(0x03);

  private final int code;

  Layer(int code) {
    this.code = code;
  }

  /** The high byte of every {@link SuiteId} of this layer. */
  int code() {
    return code;
  }
}
