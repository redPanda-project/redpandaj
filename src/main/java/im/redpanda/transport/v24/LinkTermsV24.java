package im.redpanda.transport.v24;

import im.redpanda.crypto.identity.BundleVerifier;
import im.redpanda.crypto.identity.VerifiedBundle;
import im.redpanda.crypto.policy.AppliedPolicy;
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

  /** The suites the hello of the other side named. */
  private final List<Integer> peerSuites;

  LinkTermsV24(
      SuiteRegistry registry,
      LinkNegotiator negotiator,
      NegotiatedSuite suite,
      VerifiedBundle peerBundle,
      long peerEpoch,
      long ownEpoch,
      List<Integer> peerSuites) {
    this.registry = registry;
    this.negotiator = negotiator;
    this.suite = suite;
    this.peerBundle = peerBundle;
    this.peerEpoch = peerEpoch;
    this.ownEpoch = ownEpoch;
    this.peerSuites = List.copyOf(peerSuites);
  }

  /** The policy epoch the hello of the other side named. */
  public long peerEpoch() {
    return peerEpoch;
  }

  /** The epoch of the policy this side made the handshake under: the one its hello named. */
  public long ownEpoch() {
    return ownEpoch;
  }

  /** Whether this policy still accepts the suite. */
  public boolean suiteAcceptedBy(PolicyView inForce) {
    return negotiator.stillAcceptable(suite, inForce);
  }

  /** Whether the signature set of the other side's bundle is accepted now. */
  public boolean bundleAcceptedBy(BundleVerifier bundles) {
    return peerBundle == null || bundles.acceptsSignatureSet(peerBundle);
  }

  /**
   * Whether the suite is the first of this policy's acceptance order that the other side can use
   * too. A suite its hello did not name counts as one it cannot use only if that says something:
   * its hello named this epoch or a later one, or both sides made the handshake under one epoch
   * whose policy accepted the suite.
   */
  public boolean isFirstCommonChoice(AppliedPolicy inForce) {
    for (int number : new LinkNegotiator(registry, inForce).acceptance()) {
      boolean cannot =
          !peerSuites.contains(number)
              && (peerEpoch >= inForce.epoch()
                  || (peerEpoch == ownEpoch && negotiator.acceptance().contains(number)));
      if (!cannot) {
        return negotiator.names(suite, number);
      }
    }
    return true;
  }
}
