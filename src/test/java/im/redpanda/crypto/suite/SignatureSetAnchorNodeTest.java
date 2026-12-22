package im.redpanda.crypto.suite;

/** {@link SignatureSetContract} over the registered set anchor-node-v1. */
class SignatureSetAnchorNodeTest extends SignatureSetContract {

  @Override
  protected SignatureSet set() {
    return TestSuites.standardRegistry().anchorSet("anchor-node-v1").orElseThrow();
  }

  @Override
  protected SignatureSet otherSetSharingAMember() {
    return TestSuites.standardRegistry().signatureSet("S-H").orElseThrow();
  }
}
