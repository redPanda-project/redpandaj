package im.redpanda.core;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

import im.redpanda.crypto.identity.TestSpeakers;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.NodeId;
import im.redpanda.ops.Job;
import im.redpanda.ops.JobRegistry;
import im.redpanda.routing.graph.NodeStore;
import im.redpanda.transport.RequestPeerListJob;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * Pins {@code ServerContext.ownNodeId} after T118/TD146 turned it from a second field into a value
 * derived from {@link ServerContext#getNodeId()}.
 *
 * <p>Before the change three call sites wrote the pair together:
 *
 * <pre>
 * serverContext.setNodeId(localSettings.getMyIdentity());
 * serverContext.setOwnNodeId(localSettings.getMyIdentity().getKademliaId());
 * </pre>
 *
 * <p>The tests below assert that every reachable setter order still yields exactly the value that
 * second statement produced, that an unset context still reads {@code null}, and that the one
 * behavioural difference is the intended one: a later {@code setNodeId} no longer leaves a stale id
 * behind.
 */
class ServerContextOwnNodeIdTest {

  @Test
  void unsetContextHasNoOwnNodeId() {
    assertThat(new ServerContext().getOwnNodeId()).isNull();
  }

  @Test
  void defaultContextDerivesTheIdentityTheOldPairWrote() {
    ServerContext serverContext = ServerContext.buildDefaultServerContext();

    assertThat(serverContext.getOwnNodeId())
        .isEqualTo(serverContext.getLocalSettings().getMyIdentity().getKademliaId())
        .isEqualTo(serverContext.getNodeId().getKademliaId());
  }

  @Test
  void settingTheNodeIdFirstMatchesTheOldTwoStatementIdiom() {
    LocalSettings localSettings = new LocalSettings();
    ServerContext serverContext = new ServerContext();

    serverContext.setNodeId(localSettings.getMyIdentity());

    assertThat(serverContext.getOwnNodeId())
        .isEqualTo(localSettings.getMyIdentity().getKademliaId());
  }

  @Test
  void aLaterNodeIdNoLongerLeavesAStaleOwnNodeId() {
    ServerContext serverContext = ServerContext.buildDefaultServerContext();
    NodeId first = serverContext.getNodeId();
    NodeId second = new NodeId();

    serverContext.setNodeId(second);

    assertThat(serverContext.getOwnNodeId()).isEqualTo(second.getKademliaId());
    assertThat(serverContext.getOwnNodeId()).isNotEqualTo(first.getKademliaId());
  }

  @Test
  void withProtocol24ThereIsNoIdBeforeTheIdentityIsLoaded() {
    ServerContext serverContext = ServerContext.buildDefaultServerContext();
    serverContext.setProtocol24(true);

    assertThat(serverContext.getOwnNodeId()).isNull();
  }

  @Test
  void withProtocol24TheIdIsTheStartOfTheFingerprint() {
    ServerContext serverContext = ServerContext.buildDefaultServerContext();
    serverContext.setProtocol24(true);
    TestSpeakers speakers = new TestSpeakers();
    TestSpeakers.Node own = speakers.node();
    KademliaId expected = KademliaId.fromFingerprint(own.speaker().fingerprint());
    serverContext.setOwnIdentity(own.identity());

    assertThat(serverContext.getOwnNodeId()).isEqualTo(expected);
    // also once the bundle has expired
    speakers.now += 100L * 365 * 24 * 3600;
    assertThat(own.identity().speaker()).isEmpty();
    assertThat(serverContext.getOwnNodeId()).isEqualTo(expected);
  }

  @Test
  void aGraphWithoutAnOwnNodeCanBeCleared() {
    ServerContext serverContext = ServerContext.buildDefaultServerContext();
    serverContext.setProtocol24(true);
    NodeStore store = serverContext.getNodeStore();

    assertThatCode(store::clearGraph).doesNotThrowAnyException();
    assertThat(store.getNodeGraph().vertexSet()).isEmpty();
  }

  @Test
  void withProtocol24TheGraphJobsDoNotStart() throws Exception {
    ServerContext serverContext = ServerContext.buildDefaultServerContext();
    serverContext.setProtocol24(true);

    List<Job> jobs = startNetworkJobs(serverContext);

    assertThat(jobs).hasSize(1).allMatch(RequestPeerListJob.class::isInstance);
  }

  @Test
  void withProtocol23TheGraphJobsStart() throws Exception {
    List<Job> jobs = startNetworkJobs(ServerContext.buildDefaultServerContext());

    assertThat(jobs)
        .extracting(job -> job.getClass().getSimpleName())
        .containsExactlyInAnyOrder(
            "PeerPerformanceTestSchedulerJob", "RequestPeerListJob", "NodeStoreMaintainJob");
  }

  /** Starts the network jobs, ends them again and returns them. */
  @SuppressWarnings("unchecked")
  private static List<Job> startNetworkJobs(ServerContext serverContext) throws Exception {
    Server.startNetworkJobs(serverContext);

    var running = JobRegistry.class.getDeclaredField("runningJobs");
    running.setAccessible(true);
    List<Job> jobs =
        List.copyOf(((Map<Integer, Job>) running.get(serverContext.getJobRegistry())).values());
    jobs.forEach(Job::done);
    return jobs;
  }
}
