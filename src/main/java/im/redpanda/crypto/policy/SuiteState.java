package im.redpanda.crypto.policy;

/**
 * The state a policy gives a suite (spec section 6.2). Separate from the generated enum so that a
 * value this build does not know has a meaning: it reads as {@link #FORBIDDEN}.
 */
public enum SuiteState {
  /** Offered and accepted under a testnet root only. */
  EXPERIMENTAL(im.redpanda.crypto.proto.SuiteState.EXPERIMENTAL),
  ACTIVE(im.redpanda.crypto.proto.SuiteState.ACTIVE),
  PREFERRED(im.redpanda.crypto.proto.SuiteState.PREFERRED),
  /** Accepted, no longer offered. */
  SUNSET(im.redpanda.crypto.proto.SuiteState.SUNSET),
  FORBIDDEN(im.redpanda.crypto.proto.SuiteState.FORBIDDEN);

  private final im.redpanda.crypto.proto.SuiteState wire;

  SuiteState(im.redpanda.crypto.proto.SuiteState wire) {
    this.wire = wire;
  }

  static SuiteState fromWire(int value) {
    for (SuiteState state : values()) {
      if (state.wire.getNumber() == value) {
        return state;
      }
    }
    return FORBIDDEN;
  }

  im.redpanda.crypto.proto.SuiteState wire() {
    return wire;
  }
}
