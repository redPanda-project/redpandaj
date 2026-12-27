package im.redpanda.dht;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

import im.redpanda.core.ServerContext;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.NodeId;
import im.redpanda.transport.Peer;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/** The DHT of a node with protocol 24. */
class DhtProtocol24Test {

  @Test
  void onlyNodesWithALinkAreAsked() {
    ServerContext serverContext = ServerContext.buildDefaultServerContext();
    serverContext.setProtocol24(true);
    List<Byte> sent = new CopyOnWriteArrayList<>();
    // an entry with a node id, as one of protocol 23: connected, but no node of protocol 24
    Peer other =
        new Peer("127.0.0.1", 1234, NodeId.generateWithSimpleKey()) {
          @Override
          public boolean isIntegrated() {
            return true;
          }

          @Override
          public boolean tryEnqueueFrame(byte command, byte[] payload, long time, TimeUnit unit) {
            return sent.add(command);
          }
        };
    other.setConnected(true);
    serverContext.getPeerList().add(other);
    NodeId author = NodeId.generateWithSimpleKey();
    KadContent content = new KadContent(author.exportPublic(), new byte[1]);
    content.signWith(author);

    KademliaInsertJob insert = new KademliaInsertJob(serverContext, content);
    insert.init();
    insert.work();
    KademliaSearchJob search = new KademliaSearchJob(serverContext, content.getId());
    search.init();
    search.work();

    assertThat(sent).isEmpty();
  }

  @Test
  void theStoreNeedsNoOwnIdUnderSpacePressure() {
    ServerContext serverContext = ServerContext.buildDefaultServerContext();
    serverContext.setProtocol24(true);
    KadStoreManager store = serverContext.getKadStoreManager();
    KadContent last = null;
    for (int i = 0; i < 11; i++) {
      last = new KadContent(System.currentTimeMillis(), new byte[] {(byte) i}, new byte[1 << 20]);
      last.setId(new KademliaId());
      store.put(last);
    }
    KadContent stored = last;

    // the sweep ran with the first put; make it run again
    assertThatCode(
            () -> {
              var cleanup = KadStoreManager.class.getDeclaredField("lastCleanup");
              cleanup.setAccessible(true);
              cleanup.setLong(store, 0);
              stored.setId(new KademliaId());
              store.put(stored);
            })
        .doesNotThrowAnyException();
    assertThat(store.get(stored.getId())).isNotNull();
  }
}
