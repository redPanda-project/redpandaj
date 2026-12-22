package im.redpanda.crypto.policy;

import im.redpanda.crypto.suite.RootSignatureSet;
import java.util.List;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest}: a class in {@code crypto.policy}
 * that composes a root profile of its own instead of asking the registry. Test source only.
 */
public final class PolicyRootProfileFixture {

  private PolicyRootProfileFixture() {}

  public static RootSignatureSet profileOfItsOwn() {
    return new RootSignatureSet(0x8002, "own", List.of());
  }
}
