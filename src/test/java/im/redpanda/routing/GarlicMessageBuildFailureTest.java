package im.redpanda.routing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import im.redpanda.core.ServerContext;
import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.suite.OnionSuite;
import im.redpanda.crypto.suite.Protocol23Suites;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.NodeId;
import im.redpanda.ops.Job;
import im.redpanda.routing.graph.Node;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.security.InvalidKeyException;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Building a garlic message whose layer cannot be encrypted (the destination's encryption key is
 * degenerate, so the key agreement rejects it) fails at the point of the error with an {@link
 * IllegalStateException} that carries the cause, instead of leaving the content {@code null} for a
 * later caller to trip over.
 */
class GarlicMessageBuildFailureTest {

  private static final OnionSuite SUITE = Protocol23Suites.onion();

  private static final ServerContext serverContext = ServerContext.buildDefaultServerContext();

  /** The all-zero X25519 point: any agreement with it is rejected as degenerate. */
  private static PublicKey degenerateKey() throws InvalidKeyException {
    return SUITE.keyAgreement().publicKey(new byte[SUITE.keyAgreement().publicKeyLength()]);
  }

  /** A public NodeId with a degenerate encryption key. */
  private static NodeId nodeIdWithDegenerateEncryptionKey() {
    byte[] export = NodeId.generateWithSimpleKey().exportPublic();
    byte[] verifyKeyOnly = ByteBuffer.allocate(export.length).put(export, 0, 32).array();
    return NodeId.importPublic(verifyKeyOnly);
  }

  @Test
  void degenerateDestinationKey_failsWhenTheContentIsBuilt() throws Exception {
    PublicKey key = degenerateKey();
    KademliaId destination = NodeId.generateWithSimpleKey().getKademliaId();
    GarlicMessage message = new GarlicMessage(SUITE, serverContext, destination, () -> key);
    message.addGMContent(new GMAck(7));

    assertThatThrownBy(message::getContent)
        .isExactlyInstanceOf(IllegalStateException.class)
        .hasMessageContaining(destination.toString())
        .hasCauseInstanceOf(InvalidKeyException.class);
  }

  @Test
  void degenerateKeyOfAnInnerLayer_failsTheOuterBuildWithTheCause() throws Exception {
    PublicKey key = degenerateKey();
    GarlicMessage inner =
        new GarlicMessage(
            SUITE, serverContext, NodeId.generateWithSimpleKey().getKademliaId(), () -> key);
    inner.addGMContent(new GMAck(7));

    GarlicMessage outer = new GarlicMessage(serverContext, NodeId.generateWithSimpleKey());
    outer.addGMContent(inner);

    assertThatThrownBy(outer::getContent)
        .isExactlyInstanceOf(IllegalStateException.class)
        .hasCauseInstanceOf(InvalidKeyException.class);
  }

  /**
   * A missing key is a programming error and stays a {@link NullPointerException} (see {@link
   * RoutingLayerNullKeyTest}); it already fails at build time.
   */
  @Test
  void missingDestinationKey_failsWithANullPointerExceptionWhenTheContentIsBuilt() {
    GarlicMessage message =
        new GarlicMessage(
            SUITE, serverContext, NodeId.generateWithSimpleKey().getKademliaId(), () -> null);
    message.addGMContent(new GMAck(7));

    assertThatThrownBy(message::getContent).isExactlyInstanceOf(NullPointerException.class);
  }

  @Test
  void validDestinationKey_stillBuildsAContentTheDestinationCanOpen() throws Exception {
    NodeId target = NodeId.generateWithSimpleKey();
    GarlicMessage message = new GarlicMessage(serverContext, target);
    message.addGMContent(new GMAck(7));

    byte[] content = message.getContent();

    assertThat(content).isNotNull();
    byte[] plaintext =
        new GarlicMessage(serverContext, content).decryptPayload(target.encryptionPrivateKey());
    assertThat(GarlicMessage.isWellFormedNestedContent(plaintext)).isTrue();
  }

  @Test
  void calculateNestedGarlicMessages_withADegenerateHopKey_failsWithTheCause() {
    List<Node> path = new ArrayList<>();
    Node ownNode = new Node(serverContext, serverContext.getNodeId());
    path.add(ownNode);
    path.add(new Node(serverContext, nodeIdWithDegenerateEncryptionKey()));
    path.add(new Node(serverContext, NodeId.generateWithSimpleKey()));
    path.add(ownNode);

    PeerPerformanceTestGarlicMessageJob job =
        new PeerPerformanceTestGarlicMessageJob(serverContext);

    assertThatThrownBy(() -> job.calculateNestedGarlicMessages(path, 1))
        .isExactlyInstanceOf(IllegalStateException.class)
        .hasCauseInstanceOf(InvalidKeyException.class);
  }

  /**
   * The exception ends in {@code Job.run()}: the job is done and the path is scored as failed, and
   * nothing escapes to the scheduler thread.
   */
  @Test
  void performanceJob_whoseLayersCannotBeBuilt_endsAsAFailedTestOnTheSchedulerThread()
      throws Exception {
    Node ownNode = new Node(serverContext, serverContext.getNodeId());
    Node insertNode = new Node(serverContext, NodeId.generateWithSimpleKey());
    Node badHop = new Node(serverContext, nodeIdWithDegenerateEncryptionKey());

    PeerPerformanceTestGarlicMessageJob job =
        new PeerPerformanceTestGarlicMessageJob(serverContext) {
          @Override
          public void init() {
            // the state calculatePathOrAbort() leaves behind, then the layer building of init()
            nodes = new ArrayList<>(List.of(ownNode, insertNode, badHop, ownNode));
            try {
              setField(PeerPerformanceTestGarlicMessageJob.class, this, "insertNode", insertNode);
            } catch (ReflectiveOperationException e) {
              throw new AssertionError(e);
            }
            calculateNestedGarlicMessages(nodes, getJobId());
          }
        };

    assertThatCode(job::run).doesNotThrowAnyException();

    Field done = Job.class.getDeclaredField("done");
    done.setAccessible(true);
    assertThat(done.getBoolean(job)).isTrue();
    assertThat(insertNode.getGmTestsFailed()).isEqualTo(1);
    assertThat(badHop.getGmTestsFailed()).isEqualTo(1);
  }

  private static void setField(Class<?> type, Object target, String name, Object value)
      throws ReflectiveOperationException {
    Field field = type.getDeclaredField(name);
    field.setAccessible(true);
    field.set(target, value);
  }
}
