package im.redpanda.transport;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

import im.redpanda.core.ServerContext;
import im.redpanda.identity.NodeId;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** An error in the maintenance of one peer must not stop the maintenance of the others. */
class PeerJobsFailureGuardTest {

  @AfterEach
  void tearDown() {
    ConnectionHandler.peerInHandshakes.clear();
  }

  private static ServerContext context() {
    ServerContext serverContext = ServerContext.buildDefaultServerContext();
    serverContext.setConnectionHandler(new ConnectionHandler(serverContext, false));
    ConnectionHandler.peerInHandshakes.clear();
    return serverContext;
  }

  /** Never answered and still connecting, so the loop disconnects it as timed out. */
  private static Peer timedOutPeer(int port, boolean disconnectThrows) {
    Peer peer =
        new Peer("46.224.156.238", port, NodeId.generateWithSimpleKey()) {
          @Override
          public void disconnect(String reason) {
            if (disconnectThrows) {
              throw new IllegalStateException("disconnect failed");
            }
            super.disconnect(reason);
          }
        };
    peer.isConnecting = true;
    return peer;
  }

  @Test
  void runOnce_handlesTheTimedOutPeerBehindOneWhoseDisconnectThrows() {
    ServerContext ctx = context();
    Peer broken = timedOutPeer(59558, true);
    Peer healthy = timedOutPeer(59559, false);
    ctx.getPeerList().add(broken);
    ctx.getPeerList().add(healthy);

    PeerJobs jobs = new PeerJobs(ctx);
    for (int round = 0; round < 3; round++) {
      assertThatCode(jobs::runOnce).doesNotThrowAnyException();
    }

    assertThat(healthy.isConnecting).as("the healthy peer was timed out").isFalse();
    assertThat(broken.isConnecting).as("the broken peer is still tried").isTrue();
  }

  @Test
  void maintenanceRound_survivesAnErrorInTheRound() {
    PeerJobs jobs =
        new PeerJobs(context()) {
          @Override
          void runOnce() {
            throw new IllegalStateException("round failed");
          }
        };

    assertThatCode(jobs::maintenanceRound).doesNotThrowAnyException();
  }

  /** Ends the thread under test; thrown outside of what run() guards. */
  private static final class EndOfTest extends RuntimeException {}

  @Test
  void run_startsAnotherRoundAfterOneThatThrew() throws InterruptedException {
    AtomicInteger rounds = new AtomicInteger();
    PeerJobs jobs =
        new PeerJobs(context()) {
          private int pauses;

          @Override
          void runOnce() {
            rounds.incrementAndGet();
            throw new IllegalStateException("round failed");
          }

          @Override
          void pauseBetweenRounds() {
            if (rounds.get() >= 2 || ++pauses > 10) {
              throw new EndOfTest();
            }
          }
        };
    jobs.setDaemon(true);
    // the expected end of the thread, and in a failing test the error that killed it
    jobs.setUncaughtExceptionHandler((thread, e) -> {});

    jobs.start();
    jobs.join(20_000);

    assertThat(jobs.isAlive()).as("the thread has ended").isFalse();
    assertThat(rounds).hasValue(2);
  }

  @Test
  void runOnce_handlesThePeersWhenTheReapOfStaleHandshakesThrows() {
    ServerContext ctx = context();
    Peer healthy = timedOutPeer(59559, false);
    ctx.getPeerList().add(healthy);
    PeerJobs jobs =
        new PeerJobs(ctx) {
          @Override
          void reapStaleHandshakes() {
            throw new IllegalStateException("reap failed");
          }
        };

    assertThatCode(jobs::runOnce).doesNotThrowAnyException();

    assertThat(healthy.isConnecting).as("the peer was still handled").isFalse();
  }

  @Test
  void runOnce_handlesThePeersWhenTheEvictionOfUndialablePeersThrows() {
    ServerContext ctx = context();
    boolean[] armed = new boolean[1];
    Peer broken =
        new Peer("46.224.156.238", 59558, NodeId.generateWithSimpleKey()) {
          @Override
          public boolean isDialable() {
            if (armed[0]) {
              throw new IllegalStateException("eviction failed");
            }
            return super.isDialable();
          }
        };
    Peer healthy = timedOutPeer(59559, false);
    ctx.getPeerList().add(broken);
    ctx.getPeerList().add(healthy);
    armed[0] = true;

    assertThatCode(() -> new PeerJobs(ctx).runOnce()).doesNotThrowAnyException();

    assertThat(healthy.isConnecting).as("the peer was still handled").isFalse();
  }
}
