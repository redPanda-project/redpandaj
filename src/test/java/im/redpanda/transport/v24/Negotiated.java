package im.redpanda.transport.v24;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.Layer;
import im.redpanda.crypto.SuiteId;
import im.redpanda.crypto.policy.LinkNegotiator;
import im.redpanda.crypto.policy.NegotiatedSuite;
import im.redpanda.crypto.policy.PolicyView;
import im.redpanda.crypto.suite.SuiteRegistry;
import java.util.List;

/** A negotiated LINK suite for tests, without a signed policy: a view that prefers that one. */
final class Negotiated {

  private Negotiated() {}

  static NegotiatedSuite of(SuiteRegistry registry, SuiteId suite) {
    return new LinkNegotiator(registry, only(suite)).preferred().orElseThrow();
  }

  private static PolicyView only(SuiteId suite) {
    return new PolicyView() {
      @Override
      public im.redpanda.crypto.policy.SuiteState stateOf(SuiteId id) {
        return id.equals(suite)
            ? im.redpanda.crypto.policy.SuiteState.PREFERRED
            : im.redpanda.crypto.policy.SuiteState.FORBIDDEN;
      }

      @Override
      public List<SuiteId> preferenceOrder(Layer layer) {
        return List.of(suite);
      }

      @Override
      public List<SuiteId> acceptanceOrder(Layer layer) {
        return List.of(suite);
      }

      @Override
      public boolean accepts(SuiteId id) {
        return id.equals(suite);
      }

      @Override
      public boolean acceptsSigSet(List<AlgId> algIds) {
        return false;
      }

      @Override
      public List<Layer> unusableLayers() {
        return List.of();
      }

      @Override
      public long epoch() {
        return 1;
      }

      @Override
      public boolean testnetRoot() {
        return true;
      }
    };
  }
}
