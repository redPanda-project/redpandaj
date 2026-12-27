package im.redpanda.crypto.policy;

import im.redpanda.crypto.Layer;
import im.redpanda.crypto.SuiteId;
import java.util.List;
import java.util.Optional;

/** Suite selection (spec section 4.4): pure functions of the offers and the local policy. */
public final class SuiteSelector {

  private SuiteSelector() {}

  /** What a dialer offers. It follows its policy only, never a failed handshake. */
  public static List<SuiteId> offer(PolicyView policy, Layer layer) {
    return policy.preferenceOrder(layer);
  }

  /**
   * What the accepting side selects: the first suite in its own order that was offered. Empty means
   * there is no common suite.
   */
  public static Optional<SuiteId> select(List<SuiteId> offered, PolicyView policy, Layer layer) {
    return policy.acceptanceOrder(layer).stream().filter(offered::contains).findFirst();
  }

  /** The check both sides repeat after authentication, for the layer the suite was selected for. */
  public static boolean stillAcceptable(SuiteId selected, PolicyView policy, Layer layer) {
    return policy.acceptanceOrder(layer).contains(selected);
  }
}
