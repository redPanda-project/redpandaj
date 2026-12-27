package im.redpanda.transport;

import static im.redpanda.transport.LinkTestNodes.await;
import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.Command;
import im.redpanda.core.ServerContext;
import im.redpanda.dht.KadContent;
import im.redpanda.dht.KademliaSearchJob;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.NodeId;
import im.redpanda.transport.LinkTestNodes.Node;
import im.redpanda.transport.v24.CommandV24;
import java.util.ArrayList;
import java.util.concurrent.BrokenBarrierException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** What the Kademlia jobs may queue on a link on which much waits. */
class LinksV24BulkTest {

  private static final CommandV24 HOLD = CommandV24.JOB_ACK;

  private final LinkTestNodes nodes = new LinkTestNodes();

  /** One permit lets the held link of a go on. */
  private final Semaphore release = new Semaphore(0);

  private final AtomicInteger held = new AtomicInteger();

  private Node a;
  private Node b;
  private LinkV24 atA;
  private LinkV24 atB;

  @AfterEach
  void tearDown() {
    release.release(1000);
    nodes.close();
  }

  private void link() {
    a = nodes.node();
    b = nodes.node();
    atB = b.awaitDialed(b.dial(a));
    atA = a.awaitLink();
    await(() -> atA.servicePeer() != null && atB.servicePeer() != null);
  }

  /**
   * Lets a command of b occupy the link of a: what a queues from then on waits to be sealed, so
   * nothing drains.
   */
  private void hold() {
    int before = held.get();
    assertThat(atB.send(HOLD.type(), new byte[1])).isTrue();
    await(() -> held.get() == before + 1);
  }

  private void holdOnCommand() {
    a.links
        .commands()
        .register(
            HOLD,
            null,
            request -> {
              held.incrementAndGet();
              try {
                assertThat(release.tryAcquire(20, TimeUnit.SECONDS)).isTrue();
              } catch (InterruptedException e) {
                throw new IllegalStateException(e);
              }
            });
  }

  private Peer peerOfB() {
    return a.links.servicePeers().node(b.speaker.fingerprint()).orElseThrow();
  }

  @Test
  void jobsThatQueueAtTheSameMomentDoNotGoPastTheThreshold() throws Exception {
    link();
    holdOnCommand();
    int threads = 8;
    for (int round = 0; round < 40; round++) {
      hold();
      Peer peer = peerOfB();
      // just below the threshold: room for one more
      assertThat(peer.enqueueFrame(Command.KADEMLIA_STORE, new byte[63 * 1024])).isTrue();
      CyclicBarrier start = new CyclicBarrier(threads);
      AtomicInteger queued = new AtomicInteger();
      ArrayList<Thread> jobs = new ArrayList<>();
      for (int i = 0; i < threads; i++) {
        Thread job =
            new Thread(
                () -> {
                  try {
                    start.await();
                    if (peer.tryEnqueueFrame(
                        Command.KADEMLIA_STORE, new byte[2048], 50, TimeUnit.MILLISECONDS)) {
                      queued.incrementAndGet();
                    }
                  } catch (InterruptedException | BrokenBarrierException e) {
                    throw new IllegalStateException(e);
                  }
                });
        jobs.add(job);
        job.start();
      }
      for (Thread job : jobs) {
        job.join();
      }
      assertThat(queued).hasValue(1);
      release.release();
      await(() -> atA.backlog() == 0);
    }
  }

  private static final class Search extends KademliaSearchJob {
    final CompletableFuture<Integer> found = new CompletableFuture<>();

    Search(ServerContext serverContext, KademliaId id) {
      super(serverContext, id);
    }

    @Override
    protected ArrayList<KadContent> success() {
      ArrayList<KadContent> contents = super.success();
      found.complete(contents == null ? 0 : contents.size());
      return contents;
    }
  }

  @Test
  void aSearchAsksAlsoWhileMuchWaits() throws Exception {
    link();
    holdOnCommand();
    await(() -> b.links.servicePeers().node(a.speaker.fingerprint()).isPresent());
    peerOfB().connectedSince -= 60_000;
    NodeId author = NodeId.generateWithSimpleKey();
    KadContent content = new KadContent(author.exportPublic(), new byte[100]);
    content.signWith(author);
    b.context.getKadStoreManager().put(content);
    hold();
    assertThat(peerOfB().enqueueFrame(Command.KADEMLIA_STORE, new byte[60 * 1024])).isTrue();
    assertThat(peerOfB().enqueueFrame(Command.KADEMLIA_STORE, new byte[60 * 1024])).isTrue();
    int waiting = atA.backlog();
    assertThat(waiting).isGreaterThan(LinkV24.BACKPRESSURE_BYTES);

    Search search = new Search(a.context, content.getId());
    search.start();
    await(() -> atA.backlog() > waiting);
    release.release();

    assertThat(search.found.get(20, TimeUnit.SECONDS)).isOne();
  }
}
