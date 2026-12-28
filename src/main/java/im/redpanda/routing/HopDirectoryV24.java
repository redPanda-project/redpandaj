package im.redpanda.routing;

import im.redpanda.core.ServerContext;
import im.redpanda.crypto.identity.BundleContent;
import im.redpanda.crypto.identity.BundleVerifier;
import im.redpanda.crypto.identity.Fingerprint;
import im.redpanda.crypto.identity.VerifiedBundle;
import im.redpanda.crypto.suite.OnionSuite;
import im.redpanda.identity.KademliaId;
import im.redpanda.mailbox.ReturnPath;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import lombok.extern.slf4j.Slf4j;

/**
 * Picks the onion suite and the hop keys of protocol 24 for a chosen list of hops. The keys come
 * from verified key bundles only ({@link BundleVerifier#find}), never from a peer list or a {@code
 * NodeId}; a hop is named by its fingerprint and addressed by the {@link KademliaId} of it.
 */
@Slf4j
public final class HopDirectoryV24 {

  private HopDirectoryV24() {}

  /**
   * What to build with. It holds what the bundles and the policy said at the time of the selection,
   * so it is used at once and not kept.
   */
  public static final class Selection {
    private final OnionSuite suite;
    private final List<ReturnPath.Hop> hops;
    private final long earliestNotAfter;

    Selection(OnionSuite suite, List<ReturnPath.Hop> hops, long earliestNotAfter) {
      this.suite = suite;
      this.hops = List.copyOf(hops);
      this.earliestNotAfter = earliestNotAfter;
    }

    public OnionSuite suite() {
      return suite;
    }

    /** The hops in the order asked for, at least one. */
    public List<ReturnPath.Hop> hops() {
      return hops;
    }

    /** The earliest {@code not_after} of the hops' bundles, in Unix seconds. */
    public long earliestNotAfter() {
      return earliestNotAfter;
    }
  }

  /**
   * The suite is the first of this node's preference order that every hop announces and has a key
   * for.
   *
   * @param path the hops, the first one first
   * @return empty, so that nothing is sent, on protocol 23, for no hops, for a hop without an
   *     acceptable bundle, or if no suite is common to all
   */
  public static Optional<Selection> select(ServerContext serverContext, List<Fingerprint> path) {
    BundleVerifier bundles = serverContext.getBundleVerifier();
    // there is a verifier only with a policy and a registry
    if (!serverContext.isProtocol24() || bundles == null) {
      return Optional.empty();
    }
    return select(
        bundles,
        serverContext.getNodePolicy().view().onionPreference(serverContext.getSuiteRegistry()),
        path);
  }

  static Optional<Selection> select(
      BundleVerifier bundles, List<OnionSuite> preference, List<Fingerprint> path) {
    if (path.isEmpty()) {
      return Optional.empty();
    }
    List<BundleContent> contents = new ArrayList<>();
    long earliestNotAfter = Long.MAX_VALUE;
    for (Fingerprint hop : path) {
      VerifiedBundle bundle = bundles.find(hop).orElse(null);
      if (bundle == null) {
        log.debug("no acceptable key bundle of hop {}, path not used", hop);
        return Optional.empty();
      }
      contents.add(bundle.content());
      earliestNotAfter = Math.min(earliestNotAfter, bundle.content().notAfter());
    }
    for (OnionSuite suite : preference) {
      List<ReturnPath.Hop> hops = hopsUnder(suite, path, contents);
      if (hops != null) {
        return Optional.of(new Selection(suite, hops, earliestNotAfter));
      }
    }
    log.debug("no onion suite common to all hops, path not used");
    return Optional.empty();
  }

  /** The hops with their keys for the suite, or null if one of them does not offer it. */
  private static List<ReturnPath.Hop> hopsUnder(
      OnionSuite suite, List<Fingerprint> path, List<BundleContent> contents) {
    List<ReturnPath.Hop> hops = new ArrayList<>();
    for (int i = 0; i < path.size(); i++) {
      var key = contents.get(i).hopKey(suite).orElse(null);
      if (key == null) {
        return null;
      }
      hops.add(new ReturnPath.Hop(KademliaId.fromFingerprint(path.get(i)), key.bytes()));
    }
    return hops;
  }
}
