package im.redpanda.transport;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

import im.redpanda.core.ServerContext;
import im.redpanda.identity.NodeId;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/** An error while dialling one peer must not stop the dialling of the others. */
class OutboundHandlerFailureGuardTest {

  @RegisterExtension final ClosedHandlers handlers = new ClosedHandlers();

  private ConnectionHandler dialling;

  @AfterEach
  void closeTheDialledChannels() throws IOException {
    for (PeerInHandshake handshake : new ArrayList<>(dialling.peerInHandshakes)) {
      handshake.getSocketChannel().close();
    }
  }

  private ServerContext context() {
    ServerContext ctx = ServerContext.buildDefaultServerContext();
    dialling = handlers.add(new ConnectionHandler(ctx, false));
    ctx.setConnectionHandler(dialling);
    return ctx;
  }

  private boolean wasDialled(Peer peer) {
    List<PeerInHandshake> handshakes = new ArrayList<>(dialling.peerInHandshakes);
    return handshakes.stream().anyMatch(handshake -> handshake.getPeer() == peer);
  }

  @Test
  void connectTo_stillDialsWhenTheNodeLookupThrows() {
    ServerContext ctx = context();
    // the lookup of a peer with an id dereferences the store
    ctx.setNodeStore(null);
    Peer peer = new Peer("127.0.0.1", 1, NodeId.generateWithSimpleKey());

    assertThatCode(() -> OutboundHandler.connectTo(ctx, peer)).doesNotThrowAnyException();

    assertThat(wasDialled(peer)).as("the dial was attempted after the failed lookup").isTrue();
  }

  @Test
  void runOnce_dialsThePeerBehindOneThatThrows() {
    ServerContext ctx = context();
    Peer broken =
        new Peer("127.0.0.1", 1, NodeId.generateWithSimpleKey()) {
          @Override
          ReentrantLock getWriteBufferLock() {
            throw new IllegalStateException("broken peer");
          }
        };
    Peer healthy = new Peer("127.0.0.1", 2, NodeId.generateWithSimpleKey());
    ctx.getPeerList().add(broken);
    ctx.getPeerList().add(healthy);

    OutboundHandler handler = new OutboundHandler(ctx);
    assertThatCode(handler::runOnce).doesNotThrowAnyException();

    assertThat(wasDialled(healthy)).as("the healthy peer was dialled").isTrue();
  }

  @Test
  void round_survivesAnErrorInTheRound() {
    OutboundHandler handler =
        new OutboundHandler(context()) {
          @Override
          boolean runOnce() {
            throw new IllegalStateException("round failed");
          }
        };
    // no seed lookup in the test
    handler.lastAddedKnownNodes = System.currentTimeMillis();

    assertThatCode(handler::round).doesNotThrowAnyException();
  }

  /** Ends the thread under test; thrown outside of what run() guards. */
  private static final class EndOfTest extends RuntimeException {}

  @Test
  void run_startsAnotherRoundAfterOneThatThrew() throws InterruptedException {
    AtomicInteger rounds = new AtomicInteger();
    OutboundHandler handler =
        new OutboundHandler(context()) {
          @Override
          boolean runOnce() {
            rounds.incrementAndGet();
            throw new IllegalStateException("round failed");
          }

          @Override
          void pauseBetweenRounds() {
            if (rounds.get() >= 2) {
              throw new EndOfTest();
            }
          }
        };
    // no seed lookup in the test
    handler.lastAddedKnownNodes = System.currentTimeMillis();
    handler.setDaemon(true);
    // the expected end of the thread, and in a failing test the error that killed it
    handler.setUncaughtExceptionHandler((thread, e) -> {});

    handler.start();
    handler.join(20_000);

    assertThat(handler.isAlive()).as("the thread has ended").isFalse();
    assertThat(rounds).hasValue(2);
  }
}
