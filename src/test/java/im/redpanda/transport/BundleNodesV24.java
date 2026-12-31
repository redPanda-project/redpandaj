package im.redpanda.transport;

import static im.redpanda.transport.LinkTestNodes.await;

import im.redpanda.core.TestNodePolicies;
import im.redpanda.crypto.identity.Fingerprint;
import im.redpanda.crypto.identity.TestSpeakers;
import im.redpanda.crypto.identity.VerifiedBundle;
import im.redpanda.crypto.policy.MemoryPolicyStore;
import im.redpanda.crypto.policy.PolicyService;
import im.redpanda.crypto.policy.SuiteState;
import im.redpanda.crypto.policy.TestPolicies;
import im.redpanda.crypto.policy.TestRoots;
import im.redpanda.identity.NodeId;
import im.redpanda.transport.LinkTestNodes.Node;
import im.redpanda.transport.LinkTestNodes.Settings24;
import im.redpanda.transport.v24.BundleCodecV24;
import im.redpanda.transport.v24.CommandV24;
import java.io.IOException;
import java.security.GeneralSecurityException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Function;

/**
 * Nodes wired as in operation, with a crypto policy, a bundle verifier and an identity of their
 * own, on the clock of the test.
 */
final class BundleNodesV24 implements AutoCloseable {

  /** A bundle this old is due for renewal and still valid. */
  private static final long AGE_SECONDS = Duration.ofDays(20).toSeconds();

  final LinkTestNodes nodes = new LinkTestNodes();
  private final TestPolicies policies = new TestPolicies(TestRoots.TESTNET);
  private final List<LightClientV24> clients = new ArrayList<>();

  final class Side {
    final TestSpeakers.Node own;
    final Node node;

    private Side() {
      PolicyService service =
          new PolicyService(
              TestPolicies.SUITES,
              policies.trusted(
                  1,
                  policies.signed(
                      1,
                      List.of(
                          TestPolicies.rule(TestPolicies.L_H1, SuiteState.PREFERRED),
                          TestPolicies.rule(TestPolicies.O_C1, SuiteState.PREFERRED),
                          TestPolicies.rule(TestPolicies.E_C1, SuiteState.PREFERRED)))),
              new MemoryPolicyStore());
      // the nodes judge bundles by the time of day; this one was made some time ago
      long now = System.currentTimeMillis() / 1000;
      nodes.speakers.now = now - AGE_SECONDS;
      own = nodes.speakers.node();
      nodes.speakers.now = now;
      Settings24 settings = new Settings24();
      settings.production =
          context -> {
            context.setSuiteRegistry(nodes.speakers.linkRegistry());
            context.setNodePolicy(TestNodePolicies.of(service));
            context.setOwnIdentity(own.identity());
          };
      settings.manualClock = true;
      node = nodes.node(settings);
    }

    Fingerprint fingerprint() {
      return own.speaker().fingerprint();
    }

    long seq() {
      return own.speaker().seq();
    }

    /** The {@code seq} of the bundle of {@code other} this node holds, 0 for none. */
    long heldSeq(Side other) {
      return node.context
          .getBundleVerifier()
          .find(other.fingerprint())
          .map(VerifiedBundle::content)
          .map(content -> content.seq())
          .orElse(0L);
    }

    /** Signs a new bundle with a higher {@code seq}. */
    void renew() {
      long before = seq();
      own.renew();
      if (seq() <= before) {
        throw new IllegalStateException("not renewed");
      }
    }

    Peer dial(Side other) {
      return dial(other.node.port);
    }

    Peer dial(int port) {
      Peer peer = new Peer("127.0.0.1", port);
      node.context.getPeerList().add(peer);
      node.redial(peer);
      return peer;
    }

    /** The established and attached link to {@code other}, waited for. */
    LinkV24 linkTo(Side other) {
      await(() -> find(other) != null);
      return find(other);
    }

    private LinkV24 find(Side other) {
      Fingerprint fingerprint = other.fingerprint();
      return node.established().stream()
          .filter(link -> fingerprint.equals(link.node()) && link.answerPeer() != null)
          .findFirst()
          .orElse(null);
    }

    /** Dials {@code other} and waits until both ends take services. */
    void connect(Side other) {
      dial(other);
      linkTo(other);
      other.linkTo(this);
    }

    /** Waits until this node has dialled back the node {@code other}, which has connected. */
    void dialBack(Side other) {
      await(
          () -> {
            node.links.tick();
            Peer peer = node.context.getPeerList().getByAddress("127.0.0.1", other.node.port);
            return peer != null && peer.answeredV24;
          });
    }

    /** One round of the peer list job. */
    void requestPeerList() {
      new RequestPeerListJob(node.context).work();
    }

    LightClientV24 lightClient() throws IOException, GeneralSecurityException {
      int before = node.established().size();
      LightClientV24 client = new LightClientV24(nodes, node, new NodeId());
      clients.add(client);
      await(
          () ->
              node.established().size() == before + 1
                  && node.established().stream().allMatch(link -> link.answerPeer() != null));
      return client;
    }
  }

  /** The key bundle requests a node gets, answered with what {@code answers} gives, if anything. */
  static List<Fingerprint> answering(Side side, Function<Fingerprint, byte[]> answers) {
    List<Fingerprint> requests = new CopyOnWriteArrayList<>();
    side.node
        .links
        .commands()
        .register(
            CommandV24.KEY_BUNDLE_REQUEST,
            null,
            request -> {
              Fingerprint wanted = BundleCodecV24.decodeRequest(request.body());
              requests.add(wanted);
              byte[] answer = answers.apply(wanted);
              if (answer != null) {
                request
                    .link()
                    .send(
                        CommandV24.KEY_BUNDLE_ANSWER.type(),
                        BundleCodecV24.encodeAnswer(wanted, answer));
              }
            });
    return requests;
  }

  Side side() {
    return new Side();
  }

  /** See {@link LinkTestNodes#freezeClock}. */
  void freezeClock() {
    nodes.freezeClock();
  }

  void advance(Duration time) {
    nodes.advance(time);
  }

  @Override
  public void close() throws IOException {
    for (LightClientV24 client : clients) {
      client.close();
    }
    nodes.close();
  }
}
