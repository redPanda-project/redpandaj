package im.redpanda.crypto.policy;

import im.redpanda.crypto.suite.RootSignatureSet;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest}: an entry point that hands a root
 * profile out. Test source only.
 */
public final class PolicyRootHolderFixture {

  public static RootSignatureSet published;

  private PolicyRootHolderFixture() {}

  public static RootSignatureSet profile() {
    return published;
  }
}
