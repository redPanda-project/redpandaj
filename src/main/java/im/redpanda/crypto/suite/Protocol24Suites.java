package im.redpanda.crypto.suite;

/**
 * Where protocol-24 code gets the registry and its named signature sets from. It shares the
 * registry, and so the provider discovery, of {@link Protocol23Suites}; a failure to build it is
 * reported the same way.
 */
public final class Protocol24Suites {

  private Protocol24Suites() {}

  /** The registry of this build. */
  public static SuiteRegistry registry() {
    return Protocol23Suites.registry();
  }

  /** The algorithms of a node's identity anchor (SPEC-crypto-agility §3.1). */
  public static SignatureSet nodeAnchorSet() {
    return registry().anchorSet(StandardSuites.ANCHOR_SET_NODE_V1).orElseThrow();
  }

  /** The algorithms of a node's operational signature keys (SPEC-crypto-agility §2.3). */
  public static SignatureSet nodeOperationalSet() {
    return registry().signatureSet(StandardSuites.SIGNATURE_SET_S_H).orElseThrow();
  }

  /** The algorithms of a direct identity (SPEC-crypto-agility §2.3, §3.3). */
  public static SignatureSet directIdentitySet() {
    return registry().signatureSet(StandardSuites.SIGNATURE_SET_S_C).orElseThrow();
  }
}
