package im.redpanda.crypto.suite;

/** {@link SignatureSetContract} over the registered set S-H. */
class SignatureSetShTest extends SignatureSetContract {

  @Override
  protected SignatureSet set() {
    return TestSuites.standardRegistry().signatureSet("S-H").orElseThrow();
  }

  @Override
  protected SignatureSet otherSetSharingAMember() {
    return TestSuites.standardRegistry().signatureSet("S-C").orElseThrow();
  }
}
