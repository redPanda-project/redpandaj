package im.redpanda.transport;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.NodePolicy;
import im.redpanda.core.TestNodePolicies;
import im.redpanda.crypto.identity.IdentitySpeaker;
import im.redpanda.crypto.identity.TestSpeakers;
import im.redpanda.crypto.policy.MemoryPolicyStore;
import im.redpanda.crypto.policy.PolicyDecision;
import im.redpanda.crypto.policy.SuiteState;
import im.redpanda.crypto.policy.TestPolicies;
import im.redpanda.crypto.policy.TestRoots;
import im.redpanda.transport.LinkTestNodes.Node;
import im.redpanda.transport.LinkTestNodes.RawClient;
import im.redpanda.transport.LinkTestNodes.Settings24;
import im.redpanda.transport.v24.EstablishedV24;
import im.redpanda.transport.v24.HandshakeRejectedV24;
import im.redpanda.transport.v24.HandshakeV24;
import im.redpanda.transport.v24.TestEnvironments;
import java.io.IOException;
import java.net.SocketTimeoutException;
import java.security.GeneralSecurityException;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** The links as a node builds them: {@link LinksV24#of} over a policy that changes. */
class LinksV24WiringTest {

  private static final long DAY = 24 * 60 * 60;

  private final LinkTestNodes nodes = new LinkTestNodes();
  private final TestPolicies policies = new TestPolicies(TestRoots.TESTNET);
  private final NodePolicy policy =
      TestNodePolicies.of(policies.service(1, new MemoryPolicyStore()));
  private final long today = System.currentTimeMillis() / 1000;
  private TestSpeakers.Node other;
  private IdentitySpeaker older;
  private IdentitySpeaker newer;
  private Node node;

  @BeforeEach
  void setUp() {
    TestSpeakers speakers = nodes.speakers;
    // old enough to be renewed today, young enough to be still valid (15 of 30 days)
    speakers.now = today - 16 * DAY;
    other = speakers.node();
    older = other.speaker();
    speakers.now = today;
    other.renew();
    newer = other.speaker();
    assertThat(newer.seq()).isGreaterThan(older.seq());
    TestSpeakers.Node own = speakers.node();
    Settings24 settings = new Settings24();
    settings.production =
        context -> {
          context.setSuiteRegistry(speakers.linkRegistry());
          context.setNodePolicy(policy);
          context.setOwnIdentity(own.identity());
        };
    node = nodes.node(settings);
  }

  @AfterEach
  void tearDown() {
    nodes.close();
  }

  @Test
  void theSignatureSetIsJudgedByThePolicyInEffect() throws Exception {
    assertThat(isAccepted(newer)).isTrue();

    byte[] otherSets =
        policies.signed(
            policies.bytes(
                2,
                0,
                TestPolicies.baselineRules(),
                List.of(List.of(TestPolicies.ED25519, TestPolicies.SLH_DSA))));
    assertThat(policy.accept(otherSets).decision()).isEqualTo(PolicyDecision.APPLIED);

    assertThat(isAccepted(newer)).isFalse();
  }

  @Test
  void theHandshakeFollowsThePolicyInEffect() throws Exception {
    assertThat(isAccepted(newer)).isTrue();

    // the suite of the caller is forbidden now
    byte[] withoutSuite =
        policies.signed(
            2,
            List.of(
                TestPolicies.rule(TestPolicies.L_H1, SuiteState.FORBIDDEN),
                TestPolicies.rule(TestPolicies.L_H2, SuiteState.PREFERRED),
                TestPolicies.rule(TestPolicies.O_C1, SuiteState.PREFERRED),
                TestPolicies.rule(TestPolicies.E_C1, SuiteState.PREFERRED)));
    assertThat(policy.accept(withoutSuite).decision()).isEqualTo(PolicyDecision.APPLIED);

    assertThat(isAccepted(newer)).isFalse();
  }

  @Test
  void theOlderBundleIsValidOnItsOwn() throws Exception {
    assertThat(isAccepted(older)).isTrue();
  }

  @Test
  void theNodeRemembersTheHighestBundleItHasSeen() throws Exception {
    assertThat(isAccepted(newer)).isTrue();

    assertThat(isAccepted(older)).isFalse();
  }

  /** The handshake verifies with the one verifier of the node, which the cache file is kept of. */
  @Test
  void theNodeKeepsTheBundleOfAHandshake() throws Exception {
    assertThat(isAccepted(newer)).isTrue();

    assertThat(node.context.getBundleVerifier().find(newer.fingerprint())).isPresent();
  }

  /** Dials the node by hand; true if a PING of the node arrives, false if it closes. */
  private boolean isAccepted(IdentitySpeaker speaker) throws IOException, GeneralSecurityException {
    try (RawClient client = new RawClient(node.port)) {
      try {
        return awaitsPing(client, speaker, nodes.speakers);
      } catch (SocketTimeoutException e) {
        throw e;
      } catch (IOException | HandshakeRejectedV24 e) {
        // closed by the node while this side was reading or writing, or refused with an Alert
        return false;
      }
    }
  }

  static boolean awaitsPing(RawClient client, IdentitySpeaker speaker, TestSpeakers speakers)
      throws IOException, GeneralSecurityException {
    HandshakeV24 handshake =
        HandshakeV24.dialer(
            TestEnvironments.environmentAt(
                1, speakers.verifier(), () -> new byte[32], LinkTestNodes.L_H1),
            speaker,
            0);
    for (byte[] frame : handshake.start()) {
      client.send(frame);
    }
    while (handshake.established().isEmpty()) {
      for (byte[] frame :
          handshake.receive(client.next(handshake::accepts, handshake::minimumLength))) {
        client.send(frame);
      }
    }
    EstablishedV24 session = handshake.established().orElseThrow();
    while (true) {
      EstablishedV24.Received received =
          session.receive(client.next(session::accepts, session.minimumLength()));
      for (byte[] frame : received.reply()) {
        client.send(frame);
      }
      if (received.kind() == EstablishedV24.Kind.PING) {
        return true;
      }
    }
  }
}
