package im.redpanda.routing;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.ServerContext;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.NodeId;
import im.redpanda.ops.Job;
import java.lang.reflect.Field;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * The {@link GMStoreManager} dedup key of a garlic message covers the whole layer as it is
 * addressed: the 20-byte destination as well as the ephemeral key, nonce and ciphertext. Two layers
 * that differ only in the destination are different packets and are both handled; an identical
 * layer is still recognised as already seen.
 *
 * <p>{@link GMStoreManager} is global state; every message here has a fresh random nonce and
 * ephemeral key, so entries of other tests can never collide with these.
 */
class GarlicMessageDestinationDedupTest {

  /** Offset of the destination on the wire: after the 1-byte version and the 4-byte length. */
  private static final int DESTINATION_OFFSET = 1 + 4;

  private ServerContext us;

  /** Records every ack that reaches its job. */
  private static final class RecordingJob extends PeerPerformanceTestGarlicMessageJob {
    private final List<Integer> calls;
    private final int id;

    RecordingJob(ServerContext serverContext, List<Integer> calls, int id) {
      super(serverContext);
      this.calls = calls;
      this.id = id;
    }

    @Override
    public void success() {
      calls.add(id);
    }
  }

  @BeforeEach
  void setUp() {
    us = ServerContext.buildDefaultServerContext();
  }

  @Test
  void messagesDifferingOnlyInDestinationAreNotEqual() {
    byte[] genuine = sealedToUs(1);
    byte[] copy = withOtherDestination(genuine);

    GarlicMessage a = new GarlicMessage(us, genuine);
    GarlicMessage b = new GarlicMessage(us, copy);

    assertThat(a.getDestination()).isNotEqualTo(b.getDestination());
    assertThat(a).isNotEqualTo(b);
    assertThat(b).isNotEqualTo(a);
  }

  @Test
  void identicalMessagesAreEqualWithTheSameHashCode() {
    byte[] genuine = sealedToUs(1);

    GarlicMessage a = new GarlicMessage(us, genuine);
    GarlicMessage b = new GarlicMessage(us, genuine.clone());

    assertThat(a).isEqualTo(b);
    assertThat(a.hashCode()).isEqualTo(b.hashCode());
  }

  @Test
  void copyWithOtherDestinationArrivingFirstDoesNotSuppressTheGenuineMessage() {
    List<Integer> calls = new CopyOnWriteArrayList<>();
    int ackId = 828282;
    registerJob(new RecordingJob(us, calls, 1), ackId);
    byte[] genuine = sealedToUs(ackId);
    byte[] copy = withOtherDestination(genuine);

    GMContent parsedCopy = GMParser.parse(us, copy);
    assertThat(parsedCopy)
        .as("the copy is a well-formed layer for another node and is handled as such")
        .isInstanceOf(GarlicMessage.class);
    assertThat(((GarlicMessage) parsedCopy).isTargetedToUs()).isFalse();
    assertThat(calls).isEmpty();

    GMContent parsedGenuine = GMParser.parse(us, genuine);

    assertThat(parsedGenuine)
        .as("the genuine layer is not reported as already present")
        .isInstanceOf(GarlicMessage.class);
    assertThat(((GarlicMessage) parsedGenuine).isTargetedToUs()).isTrue();
    List<GMContent> nested = ((GarlicMessage) parsedGenuine).getGMContent();
    assertThat(nested).hasSize(1);
    assertThat(((GMAck) nested.get(0)).getAckid()).isEqualTo(ackId);
    assertThat(calls).containsExactly(1);
  }

  @Test
  void eachOfTwoDestinationVariantsIsStoredOnce() {
    byte[] genuine = sealedToUs(1);
    byte[] copy = withOtherDestination(genuine);

    assertThat(GMParser.parse(us, copy)).isNotNull();
    assertThat(GMParser.parse(us, genuine)).isNotNull();

    assertThat(GMParser.parse(us, copy.clone())).isNull();
    assertThat(GMParser.parse(us, genuine.clone())).isNull();
  }

  @Test
  void exactDuplicateIsStillReportedAsAlreadyPresent() {
    List<Integer> calls = new CopyOnWriteArrayList<>();
    int ackId = 838383;
    registerJob(new RecordingJob(us, calls, 1), ackId);
    byte[] genuine = sealedToUs(ackId);

    assertThat(GMParser.parse(us, genuine)).isInstanceOf(GarlicMessage.class);
    assertThat(GMParser.parse(us, genuine.clone()))
        .as("an identical layer is deduplicated")
        .isNull();
    assertThat(calls).containsExactly(1);
  }

  // ---------------------------------------------------------------- helpers

  /** A garlic layer addressed to us carrying one ack, as it arrives on the wire. */
  private byte[] sealedToUs(int ackId) {
    GarlicMessage message =
        new GarlicMessage(us, NodeId.importPublic(us.getNodeId().exportPublic()));
    message.addGMContent(new GMAck(ackId));
    return message.getContent().clone();
  }

  /** The same bytes with a different, random destination; ephemeral key, nonce, ciphertext kept. */
  private static byte[] withOtherDestination(byte[] wire) {
    byte[] copy = wire.clone();
    byte[] other = new NodeId().getKademliaId().getBytes();
    System.arraycopy(other, 0, copy, DESTINATION_OFFSET, KademliaId.ID_LENGTH_BYTES);
    return copy;
  }

  private void registerJob(Job job, int jobId) {
    try {
      Field jobIdField = Job.class.getDeclaredField("jobId");
      jobIdField.setAccessible(true);
      jobIdField.setInt(job, jobId);
    } catch (ReflectiveOperationException e) {
      throw new IllegalStateException(e);
    }
    us.getJobRegistry().register(jobId, job);
  }
}
