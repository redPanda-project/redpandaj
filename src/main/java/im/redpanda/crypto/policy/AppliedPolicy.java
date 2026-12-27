package im.redpanda.crypto.policy;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.Layer;
import im.redpanda.crypto.SuiteId;
import im.redpanda.crypto.identity.OwnBundlePolicy;
import im.redpanda.crypto.suite.LinkSuite;
import im.redpanda.crypto.suite.SuiteRegistry;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** The view of one verified policy. Immutable. */
public final class AppliedPolicy implements PolicyView {

  private final SuiteRegistry registry;
  private final PolicyContent content;
  private final byte[] signedPolicy;
  private final boolean testnetRoot;

  /** The states of the suites this build can use, in the order of the rules. */
  private final Map<SuiteId, SuiteState> states = new LinkedHashMap<>();

  AppliedPolicy(SuiteRegistry registry, PolicyVerifier.Verified verified, boolean testnetRoot) {
    this(registry, verified.content(), verified.signedPolicy(), testnetRoot);
  }

  /** Of a policy whose root signatures the caller has verified. */
  AppliedPolicy(
      SuiteRegistry registry, PolicyContent content, byte[] signedPolicy, boolean testnetRoot) {
    this.registry = registry;
    this.content = content;
    this.signedPolicy = signedPolicy.clone();
    this.testnetRoot = testnetRoot;
    for (SuiteRule rule : content.rules()) {
      if (usable(rule.suite())) {
        states.put(rule.suite(), rule.state());
      }
    }
  }

  private boolean usable(SuiteId suite) {
    return registry.link(suite).filter(LinkSuite::usesKem).isPresent()
        || registry.onion(suite).isPresent()
        || registry.e2e(suite).isPresent();
  }

  PolicyContent content() {
    return content;
  }

  /** A copy of the {@code SignedPolicy} bytes, to pass on. */
  public byte[] signedPolicy() {
    return signedPolicy.clone();
  }

  @Override
  public SuiteState stateOf(SuiteId suite) {
    return states.getOrDefault(suite, SuiteState.FORBIDDEN);
  }

  @Override
  public List<SuiteId> preferenceOrder(Layer layer) {
    return inStates(layer, offered());
  }

  @Override
  public List<SuiteId> acceptanceOrder(Layer layer) {
    return inStates(layer, accepted());
  }

  @Override
  public boolean accepts(SuiteId suite) {
    return accepted().contains(stateOf(suite));
  }

  private List<SuiteState> offered() {
    return testnetRoot
        ? Arrays.asList(SuiteState.PREFERRED, SuiteState.ACTIVE, SuiteState.EXPERIMENTAL)
        : Arrays.asList(SuiteState.PREFERRED, SuiteState.ACTIVE);
  }

  private List<SuiteState> accepted() {
    return testnetRoot
        ? Arrays.asList(
            SuiteState.PREFERRED, SuiteState.ACTIVE, SuiteState.SUNSET, SuiteState.EXPERIMENTAL)
        : Arrays.asList(SuiteState.PREFERRED, SuiteState.ACTIVE, SuiteState.SUNSET);
  }

  private List<SuiteId> inStates(Layer layer, List<SuiteState> order) {
    List<SuiteId> shipped = registry.shipped(layer);
    List<SuiteId> result = new ArrayList<>();
    for (SuiteState state : order) {
      states.forEach(
          (suite, own) -> {
            if (own.equals(state) && shipped.contains(suite)) {
              result.add(suite);
            }
          });
    }
    return List.copyOf(result);
  }

  @Override
  public boolean acceptsSigSet(List<AlgId> algIds) {
    return content.sigSets().stream().anyMatch(algIds::containsAll)
        && algIds.stream()
            .allMatch(id -> content.sigSets().stream().anyMatch(set -> set.contains(id)));
  }

  /** What this policy demands of the node's own key bundle. */
  public OwnBundlePolicy.Demand bundleDemand() {
    return new OwnBundlePolicy.Demand(this, epoch(), this, acceptanceOrder(Layer.ONION));
  }

  @Override
  public List<Layer> unusableLayers() {
    List<Layer> result = new ArrayList<>();
    for (Layer layer : Layer.values()) {
      if (preferenceOrder(layer).stream()
          .allMatch(suite -> stateOf(suite).equals(SuiteState.EXPERIMENTAL))) {
        result.add(layer);
      }
    }
    return List.copyOf(result);
  }

  @Override
  public long epoch() {
    return content.epoch();
  }

  @Override
  public boolean testnetRoot() {
    return testnetRoot;
  }

  @Override
  public String toString() {
    return "AppliedPolicy[epoch=" + content.epoch() + "]";
  }
}
