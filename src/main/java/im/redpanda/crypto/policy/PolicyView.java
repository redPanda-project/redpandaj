package im.redpanda.crypto.policy;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.Layer;
import im.redpanda.crypto.SuiteId;
import im.redpanda.crypto.identity.SigSetPolicy;
import im.redpanda.crypto.suite.OnionSuite;
import im.redpanda.crypto.suite.Suite;
import im.redpanda.crypto.suite.SuiteRegistry;
import java.util.List;
import java.util.Optional;

/**
 * What a policy allows this build to use (spec section 6.2). A policy chooses only among the suites
 * the build ships: any other suite is {@link SuiteState#FORBIDDEN}, and so are a shipped suite
 * without a rule and, under every policy, a LINK row without a KEM (the protocol-23 link).
 */
public interface PolicyView extends SigSetPolicy {

  SuiteState stateOf(SuiteId suite);

  /**
   * What to offer and produce, best first: {@code PREFERRED} in the order of the rules, then {@code
   * ACTIVE}, then, under a testnet root only, {@code EXPERIMENTAL}.
   */
  List<SuiteId> preferenceOrder(Layer layer);

  /**
   * What to accept, best first: {@code PREFERRED}, {@code ACTIVE}, {@code SUNSET}, then, under a
   * testnet root only, {@code EXPERIMENTAL}.
   */
  List<SuiteId> acceptanceOrder(Layer layer);

  /** Whether the suite is in the {@link #acceptanceOrder} of its layer. */
  boolean accepts(SuiteId suite);

  /**
   * {@link #accepts(SuiteId)} of a registry row, for protocol code, which holds suites and no ids.
   */
  default boolean accepts(Suite suite) {
    return accepts(suite.id());
  }

  /**
   * The ONION suites of {@link #preferenceOrder} as registry rows, for protocol code, which holds
   * suites and no ids.
   */
  default List<OnionSuite> onionPreference(SuiteRegistry registry) {
    return preferenceOrder(Layer.ONION).stream()
        .map(registry::onion)
        .flatMap(Optional::stream)
        .toList();
  }

  /**
   * Whether an identity may sign with these algorithms: all members of at least one accepted set,
   * and none that is in no accepted set.
   */
  @Override
  boolean acceptsSigSet(List<AlgId> algIds);

  /**
   * The layers without a shipped suite that is {@code PREFERRED} or {@code ACTIVE} (rule 4). Not
   * empty means this build needs an update.
   */
  List<Layer> unusableLayers();

  long epoch();

  /** Whether the root this build trusts is a testnet profile. */
  boolean testnetRoot();
}
