package im.redpanda.transport;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

import im.redpanda.core.ServerContext;
import im.redpanda.identity.NodeId;
import java.util.concurrent.locks.ReentrantLock;
import org.junit.jupiter.api.Test;

/** An error while dialling one peer must not stop the dialling of the others. */
class OutboundHandlerFailureGuardTest {

  /** A port out of range makes the dial fail at once, without network access. */
  private static Peer peer(int host) {
    return new Peer("203.0.113." + host, 70000, NodeId.generateWithSimpleKey());
  }

  @Test
  void connectTo_stillDialsWhenTheNodeLookupThrows() {
    ServerContext ctx = ServerContext.buildDefaultServerContext();
    // the lookup of a peer with an id dereferences the store
    ctx.setNodeStore(null);
    Peer peer = peer(1);

    boolean[] result = new boolean[1];
    assertThatCode(() -> result[0] = OutboundHandler.connectTo(ctx, peer))
        .doesNotThrowAnyException();

    assertThat(result[0]).as("the dial was tried and failed on the port").isFalse();
  }

  @Test
  void runOnce_dialsThePeerBehindOneThatThrows() {
    ServerContext ctx = ServerContext.buildDefaultServerContext();
    ctx.setConnectionHandler(new ConnectionHandler(ctx, false));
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

    try {
      assertThat(healthy.isConnecting).as("the healthy peer was claimed for a dial").isTrue();
    } finally {
      healthy.disconnect("test done");
      ConnectionHandler.peerInHandshakes.clear();
    }
  }
}
