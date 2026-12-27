package im.redpanda.dht;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

import im.redpanda.core.Command;
import im.redpanda.core.ServerContext;
import im.redpanda.crypto.identity.Fingerprint;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.NodeId;
import im.redpanda.transport.Peer;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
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

  /** A node with a link: a new {@link Peer} for every link of the same node. */
  private static Peer linked(NodeId id, boolean integrated, List<Byte> sent) {
    return linked(id, integrated, null, sent);
  }

  /** An integrated one that takes no frame for the jobs while {@code busy}. */
  private static Peer linked(NodeId id, AtomicBoolean busy, List<Byte> sent) {
    return linked(id, true, busy, sent);
  }

  private static Peer linked(NodeId id, boolean integrated, AtomicBoolean busy, List<Byte> sent) {
    Peer peer =
        new Peer("127.0.0.1", 1, id) {
          @Override
          public boolean isIntegrated() {
            return integrated;
          }

          @Override
          public Fingerprint fingerprintOfNodeV24() {
            return new Fingerprint(new byte[Fingerprint.LENGTH]);
          }

          @Override
          public boolean tryEnqueueFrame(byte command, byte[] payload, long time, TimeUnit unit) {
            return (busy == null || !busy.get()) && sent.add(command);
          }
        };
    peer.setConnected(true);
    return peer;
  }

  @Test
  void aStoreGoesToTheNewLinkOfANodeThatReconnected() {
    ServerContext serverContext = ServerContext.buildDefaultServerContext();
    serverContext.setProtocol24(true);
    NodeId node = NodeId.generateWithSimpleKey();
    List<Byte> first = new CopyOnWriteArrayList<>();
    List<Byte> second = new CopyOnWriteArrayList<>();
    Peer before = linked(node, false, first);
    serverContext.getPeerList().add(before);
    NodeId author = NodeId.generateWithSimpleKey();
    KadContent content = new KadContent(author.exportPublic(), new byte[1]);
    content.signWith(author);
    KademliaInsertJob insert = new KademliaInsertJob(serverContext, content);
    insert.init();
    // too fresh a link to be asked yet
    insert.work();

    serverContext.getPeerList().removeExact(before);
    before.setConnected(false);
    Peer after = linked(node, true, second);
    serverContext.getPeerList().add(after);
    insert.work();

    assertThat(first).isEmpty();
    assertThat(second).containsExactly(Command.KADEMLIA_STORE);
  }

  @Test
  void aNodeThatHasTheRecordIsNotSentItAgainOverItsNewLink() {
    ServerContext serverContext = ServerContext.buildDefaultServerContext();
    serverContext.setProtocol24(true);
    NodeId node = NodeId.generateWithSimpleKey();
    List<Byte> first = new CopyOnWriteArrayList<>();
    List<Byte> second = new CopyOnWriteArrayList<>();
    Peer before = linked(node, true, first);
    serverContext.getPeerList().add(before);
    KademliaInsertJob insert = new KademliaInsertJob(serverContext, record());
    insert.init();
    insert.work();
    insert.ack(before);

    serverContext.getPeerList().removeExact(before);
    before.setConnected(false);
    serverContext.getPeerList().add(linked(node, true, second));
    insert.work();

    assertThat(first).containsExactly(Command.KADEMLIA_STORE);
    assertThat(second).isEmpty();
  }

  @Test
  void aStoreWaitsForABusyNearestNodeAndDoesNotGoToFartherOnesInstead() {
    ServerContext serverContext = ServerContext.buildDefaultServerContext();
    serverContext.setProtocol24(true);
    KadContent content = record();
    AtomicBoolean busy = new AtomicBoolean(true);
    List<List<Byte>> sent = new ArrayList<>();
    List<Peer> ranked = new ArrayList<>();
    for (int rank = 0; rank < 3; rank++) {
      List<Byte> frames = new CopyOnWriteArrayList<>();
      sent.add(frames);
      // the id of the record with the last byte changed: the nearer, the smaller the change
      byte[] id = content.getId().getBytes().clone();
      id[id.length - 1] ^= (byte) (rank + 1);
      ranked.add(linked(new NodeId(new KademliaId(id)), rank == 0 ? busy : null, frames));
      serverContext.getPeerList().add(ranked.get(rank));
    }
    AtomicBoolean ended = new AtomicBoolean();
    KademliaInsertJob insert =
        new KademliaInsertJob(serverContext, content) {
          @Override
          public void done() {
            ended.set(true);
          }
        };
    insert.init();

    insert.work();
    insert.work();

    assertThat(sent.get(0)).isEmpty();
    assertThat(sent.get(1)).hasSize(1);
    assertThat(sent.get(2)).isEmpty();

    // also with two confirmations of others it does not end without the nearest
    insert.ack(ranked.get(1));
    insert.ack(ranked.get(2));
    insert.work();
    assertThat(ended).isFalse();
    busy.set(false);
    insert.work();

    assertThat(sent.get(0)).hasSize(1);
    assertThat(sent.get(2)).isEmpty();
    assertThat(ended).isTrue();
  }

  private static KadContent record() {
    NodeId author = NodeId.generateWithSimpleKey();
    KadContent content = new KadContent(author.exportPublic(), new byte[1]);
    content.signWith(author);
    return content;
  }

  @Test
  void anAnswerAboveTheFrameLimitDoesNotStopTheSmallerOnesAfterIt() {
    ServerContext serverContext = ServerContext.buildDefaultServerContext();
    serverContext.setProtocol24(true);
    List<Integer> sent = new CopyOnWriteArrayList<>();
    Peer asker =
        new Peer("127.0.0.1", 1) {
          @Override
          public boolean fitsFrame(byte command, int bodyLength) {
            return bodyLength < 1_000;
          }

          // as a link does: what does not fit is refused
          @Override
          public boolean enqueueFrame(byte command, byte[] payload) {
            return fitsFrame(command, payload.length) && sent.add(payload.length);
          }
        };
    asker.setConnected(true);
    NodeId author = NodeId.generateWithSimpleKey();
    KadContent large = new KadContent(1_000, author.exportPublic(), new byte[2_000]);
    large.signWith(author);
    KadContent small = new KadContent(2_000, author.exportPublic(), new byte[1]);
    small.signWith(author);
    KademliaSearchJobAnswerPeer answer =
        new KademliaSearchJobAnswerPeer(serverContext, large.getId(), asker, 1);
    answer.ack(large, asker);
    answer.ack(small, asker);

    answer.success();

    assertThat(sent).hasSize(1);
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
