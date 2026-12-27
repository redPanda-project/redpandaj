package im.redpanda.transport.v24;

import im.redpanda.crypto.identity.BundleVerifier;
import im.redpanda.crypto.identity.VerifiedBundle;
import im.redpanda.crypto.policy.LinkNegotiator;
import im.redpanda.crypto.policy.NegotiatedSuite;
import im.redpanda.crypto.policy.PolicyView;
import im.redpanda.crypto.suite.SuiteRegistry;
import java.util.List;

/**
 * What a finished handshake has agreed on: the LINK suite, the bundle of the other side and the
 * policy epochs of both sides. A link outlives the policy it was made under; this answers what a
 * later one says about it.
 */
public final class LinkTermsV24 {

  private final SuiteRegistry registry;
  private final LinkNegotiator negotiator;
  private final NegotiatedSuite suite;

  /** Null for a light client. */
  private final VerifiedBundle peerBundle;

  private final long peerEpoch;
  private final long ownEpoch;

  LinkTermsV24(
      SuiteRegistry registry,
      LinkNegotiator negotiator,
      NegotiatedSuite suite,
      VerifiedBundle peerBundle,
      long peerEpoch,
      long ownEpoch) {
    this.registry = registry;
    this.negotiator = negotiator;
    this.suite = suite;
    this.peerBundle = peerBundle;
    this.peerEpoch = peerEpoch;
    this.ownEpoch = ownEpoch;
  }

  /** The policy epoch the hello of the other side named. */
  public long peerEpoch() {
    return peerEpoch;
  }

  /** The epoch of the policy this side made the handshake under: the one its hello named. */
  public long ownEpoch() {
    return ownEpoch;
  }

  /** Whether this policy accepts the suite and the signature set of the other side's bundle. */
  public boolean acceptedBy(PolicyView inForce, BundleVerifier bundles) {
    return negotiator.stillAcceptable(suite, inForce)
        && (peerBundle == null || bundles.acceptsSignatureSet(peerBundle));
  }

  /** Whether the suite is the first of the acceptance order of this policy. */
  public boolean isFirstChoice(PolicyView inForce) {
    List<Integer> order = new LinkNegotiator(registry, inForce).acceptance();
    return !order.isEmpty() && negotiator.names(suite, order.get(0));
  }
}
