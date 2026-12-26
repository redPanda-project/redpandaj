package im.redpanda.transport;

import static im.redpanda.transport.LinkTestNodes.await;
import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.crypto.SuiteId;
import im.redpanda.ops.Log;
import im.redpanda.transport.LinkTestNodes.Logged;
import im.redpanda.transport.LinkTestNodes.Node;
import im.redpanda.transport.LinkTestNodes.RawClient;
import im.redpanda.transport.LinkTestNodes.Settings24;
import im.redpanda.transport.v24.EstablishedV24;
import im.redpanda.transport.v24.FrameTypeV24;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.logging.log4j.Level;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** The protocol-24 links of a node over real sockets. */
class LinksV24Test {

  private final LinkTestNodes nodes = new LinkTestNodes();

  @AfterEach
  void tearDown() {
    nodes.close();
  }

  private Node node(SuiteId... suites) {
    Settings24 settings = new Settings24();
    settings.suites = suites;
    return nodes.node(settings);
  }

  @ParameterizedTest
  @ValueSource(ints = {0x0111, 0x0112})
  void twoNodesConnectAndPingEachOther(int suite) {
    Node a = node(SuiteId.of(suite));
    Node b = node(SuiteId.of(suite));

    Peer peer = a.dial(b);
    LinkV24 dialed = a.awaitDialed(peer);
    LinkV24 acceptedLink = b.awaitLink();

    assertThat(dialed.peerFingerprint()).contains(b.speaker.fingerprint());
    assertThat(acceptedLink.peerFingerprint()).contains(a.speaker.fingerprint());
    assertThat(peer.linkV24).isSameAs(dialed);
    assertThat(peer.isConnecting).isFalse();
    assertThat(peer.retries).isZero();
    assertThat(peer.isConnected()).isFalse();
    assertThat(b.halfOpen()).isZero();
    // the acceptor sends first, at once
    await(() -> dialed.pingsReceived() == 1 && acceptedLink.pongsReceived() == 1);

    nodes.advance(Duration.ofSeconds(2));
    a.links.tick();
    b.links.tick();
    await(() -> dialed.pongsReceived() >= 1 && acceptedLink.pingsReceived() >= 1);
  }

  @Test
  void aLinkOverMoreThan70SecondsStaysTheOneLinkOfOneDial() {
    Node a = node(LinkTestNodes.L_H1);
    Node b = node(LinkTestNodes.L_H1);
    Peer peer = a.dial(b);
    LinkV24 dialed = a.awaitLink();
    LinkV24 acceptedLink = b.awaitLink();
    // the dialer may send only after the first frame of the acceptor
    await(() -> dialed.pingsReceived() >= 1);
    PeerJobs jobs = new PeerJobs(a.context);

    for (int i = 0; i < 15; i++) {
      long dialedBefore = dialed.pongsReceived();
      long acceptedBefore = acceptedLink.pongsReceived();
      nodes.advance(Duration.ofSeconds(5));
      a.links.tick();
      b.links.tick();
      await(
          () ->
              dialed.pongsReceived() > dialedBefore
                  && acceptedLink.pongsReceived() > acceptedBefore);
      // what the peer jobs and the outbound thread see of a peer long after its dial
      peer.setLastPongReceived(System.currentTimeMillis() - 100_000);
      jobs.runOnce();
      assertThat(OutboundHandler.claimForDial(peer)).isFalse();
      assertThat(OutboundHandler.isAddressAlreadyInUse(a.context.getPeerList().snapshot(), peer))
          .isTrue();
    }

    assertThat(a.established()).containsExactly(dialed);
    assertThat(b.established()).containsExactly(acceptedLink);
    assertThat(b.accepted).hasValue(1);
    assertThat(a.context.getPeerList().snapshot()).contains(peer);
  }

  /** Whoever sees a PONG counted must see its time: the clock is read before the count. */
  @Test
  void theTimeOfAPongIsSetBeforeThePongIsCounted() {
    AtomicReference<Node> acceptor = new AtomicReference<>();
    List<Long> countedAtClockReading = new CopyOnWriteArrayList<>();
    Settings24 settings = new Settings24();
    // on the accepting side the only clock reading while a frame is handled is that of a PONG
    settings.onClock =
        () -> {
          if (LinkTestNodes.inLinkMethod("traffic")) {
            countedAtClockReading.add(acceptor.get().links.links().get(0).pongsReceived());
          }
        };
    acceptor.set(nodes.node(settings));
    Node a = node(LinkTestNodes.L_H1);

    a.dial(acceptor.get());
    LinkV24 acceptedLink = acceptor.get().awaitLink();
    await(() -> acceptedLink.pongsReceived() == 1);

    assertThat(countedAtClockReading).containsExactly(0L);
  }

  /** A link that no longer is in the set has already queued the task that erases its keys. */
  @Test
  void aClosedLinkQueuesItsLastTaskBeforeItLeavesTheSet() throws Exception {
    CountDownLatch inWorker = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    AtomicReference<Node> node = new AtomicReference<>();
    AtomicReference<LinkV24> closing = new AtomicReference<>();
    List<Integer> waitingAtRelease = new CopyOnWriteArrayList<>();
    Settings24 narrow = new Settings24();
    narrow.workers = 1;
    narrow.onKem =
        () -> {
          inWorker.countDown();
          awaitLatch(release);
        };
    // also called when a link is authenticated: only the closed one counts
    narrow.onRelease =
        handle -> {
          LinkV24 link = closing.get();
          if (handle == link && link.state() == LinkV24.State.CLOSED) {
            waitingAtRelease.add(node.get().links.waitingLinks());
          }
        };
    node.set(nodes.node(narrow));
    Node b = node.get();
    Node a = node(LinkTestNodes.L_H1);
    try {
      a.dial(b);
      awaitLatch(inWorker);
      LinkV24 busy = b.links.links().get(0);
      // says nothing, so its link never had a task
      try (RawClient silent = new RawClient(b.port)) {
        await(() -> b.links.links().size() == 2);
        // the accepting thread holds this lock until the link is registered
        ConnectionHandler.selectorLock.lock();
        ConnectionHandler.selectorLock.unlock();
        closing.set(b.links.links().stream().filter(link -> link != busy).findFirst().get());
        assertThat(b.links.waitingLinks()).isZero();

        closing.get().close("test");

        assertThat(waitingAtRelease).containsExactly(1);
      }
    } finally {
      release.countDown();
    }
  }

  @Test
  void aLinkWithoutPongFor65SecondsIsClosed() {
    Node a = node(LinkTestNodes.L_H1);
    Node b = node(LinkTestNodes.L_H1);
    Peer peer = a.dial(b);
    a.awaitLink();
    b.awaitLink();

    nodes.advance(Duration.ofSeconds(66));
    a.links.tick();

    await(() -> a.links.links().isEmpty() && b.links.links().isEmpty());
    assertThat(peer.linkV24).isNull();
    assertThat(peer.isConnecting).isFalse();
  }

  @Test
  void reconnectsDoNotCountAgainstAPeerWithoutId() {
    Node a = node(LinkTestNodes.L_H1);
    Node b = node(LinkTestNodes.L_H1);
    Peer peer = a.dial(b);

    for (int i = 0; i < 6; i++) {
      a.awaitDialed(peer);
      b.awaitLink().close("test");
      await(() -> peer.linkV24 == null);
      assertThat(peer.retries).isZero();
      a.redial(peer);
    }

    a.awaitDialed(peer);
    assertThat(peer.retries).isZero();
    assertThat(a.context.getPeerList().snapshot()).contains(peer);
  }

  @Test
  void theSelectorThreadRunsNoneOfTheCryptography() {
    Set<Thread> threads = ConcurrentHashMap.newKeySet();
    AtomicInteger operations = new AtomicInteger();
    Runnable record =
        () -> {
          threads.add(Thread.currentThread());
          operations.incrementAndGet();
        };
    Settings24 settings = new Settings24();
    settings.onKem = record;
    settings.onSign = record;
    Node a = nodes.node(settings);
    Node b = nodes.node(settings);

    a.dial(b);
    a.awaitLink();
    b.awaitLink();

    // key pair, encapsulation, decapsulation and the two operational signatures of each side
    assertThat(operations.get()).isGreaterThanOrEqualTo(7);
    assertThat(threads)
        .doesNotContain(nodes.selectorThread())
        .allMatch(thread -> thread.getName().startsWith("link24-worker-"));
  }

  @Test
  void aNodeThatIsNotReadyNeitherDialsNorAnswers() throws IOException {
    Settings24 notReady = new Settings24();
    notReady.ready = false;
    Node a = nodes.node(notReady);
    Peer peer = new Peer("127.0.0.1", a.port);

    assertThat(OutboundHandler.connectTo(a.context, peer)).isFalse();
    assertThat(peer.retries).isZero();
    assertThat(peer.isConnecting).isFalse();
    try (RawClient client = new RawClient(a.port)) {
      assertThat(client.closedByNode()).isTrue();
    }
    assertThat(a.links.links()).isEmpty();
    assertThat(a.halfOpen()).isZero();
  }

  @Test
  void aProtocol23HelloIsClosedWithoutAnyKeyOperation() throws IOException {
    AtomicInteger operations = new AtomicInteger();
    Settings24 settings = new Settings24();
    settings.onKem = operations::incrementAndGet;
    settings.onSign = operations::incrementAndGet;
    Node a = nodes.node(settings);
    byte[] hello = new byte[30];
    System.arraycopy("k3gV".getBytes(java.nio.charset.StandardCharsets.US_ASCII), 0, hello, 0, 4);
    hello[4] = 23;

    try (RawClient client = new RawClient(a.port)) {
      client.send(hello);
      assertThat(client.closedByNode()).isTrue();
    }

    // the slot is released a moment after the link has left the set
    await(() -> a.links.links().isEmpty() && a.halfOpen() == 0);
    assertThat(operations).hasValue(0);
  }

  @Test
  void aProtocol23NodeThatDialsIsClosedEarly() {
    AtomicInteger operations = new AtomicInteger();
    Settings24 settings = new Settings24();
    settings.onKem = operations::incrementAndGet;
    settings.onSign = operations::incrementAndGet;
    Node on = nodes.node(settings);
    Node off = nodes.protocol23Node();
    Peer peer = new Peer("127.0.0.1", on.port);
    off.context.getPeerList().add(peer);

    // protocol 23 attaches to its key only after registering it, and the selector drops a key
    // without attachment: keep the selector thread out until the dial is done
    ConnectionHandler.selectorLock.lock();
    try {
      ConnectionHandler.selector.wakeup();
      await(() -> ConnectionHandler.selectorLock.hasQueuedThread(nodes.selectorThread()));
      assertThat(OutboundHandler.connectTo(off.context, peer)).isTrue();
    } finally {
      ConnectionHandler.selectorLock.unlock();
    }

    await(() -> on.accepted.get() == 1 && on.links.links().isEmpty());
    await(() -> ConnectionHandler.peerInHandshakes.isEmpty());
    assertThat(operations).hasValue(0);
    assertThat(peer.linkV24).isNull();
    assertThat(peer.retries).isOne();
  }

  @Test
  void aProtocol23NodeIsNotDialledForEver() {
    Node on = node(LinkTestNodes.L_H1);
    Node off = nodes.protocol23Node();
    Peer peer = on.dial(off);

    for (int attempt = 2; attempt <= 5; attempt++) {
      await(() -> !peer.isConnecting && peer.linkV24 == null);
      on.redial(peer);
    }
    await(() -> !peer.isConnecting && peer.linkV24 == null);
    await(() -> ConnectionHandler.peerInHandshakes.isEmpty() && on.links.links().isEmpty());

    // never reset by a handshake: the outbound thread drops a peer without id at five
    assertThat(peer.retries).isEqualTo(5);
    assertThat(off.accepted).hasValue(5);
  }

  @Test
  void aHandshakeThatExpiresFirstIsDroppedByItsWorker() throws Exception {
    CountDownLatch inWorker = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    Settings24 blocking = new Settings24();
    blocking.nonces =
        () -> {
          inWorker.countDown();
          awaitLatch(release);
          return new byte[32];
        };
    Node b = nodes.node(blocking);
    Node a = node(LinkTestNodes.L_H1);
    Peer peer = a.dial(b);
    awaitLatch(inWorker);
    LinkV24 pending = b.links.links().get(0);

    assertThat(pending.expire()).isTrue();
    release.countDown();

    await(() -> peer.linkV24 == null && a.links.links().isEmpty());
    assertThat(pending.state()).isEqualTo(LinkV24.State.CLOSED);
    assertThat(pending.peerFingerprint()).isEmpty();
    assertThat(b.links.links()).isEmpty();
    assertThat(b.halfOpen()).isZero();
    assertThat(peer.isConnecting).isFalse();
  }

  @Test
  void anEstablishedLinkDoesNotExpire() {
    Node a = node(LinkTestNodes.L_H1);
    Node b = node(LinkTestNodes.L_H1);
    a.dial(b);
    LinkV24 dialed = a.awaitLink();
    LinkV24 acceptedLink = b.awaitLink();

    assertThat(dialed.expire()).isFalse();
    assertThat(acceptedLink.expire()).isFalse();
    nodes.advance(Duration.ofSeconds(11));
    new PeerJobs(b.context).reapStaleHandshakes();

    assertThat(a.established()).containsExactly(dialed);
    assertThat(b.established()).containsExactly(acceptedLink);
  }

  @Test
  void theReaperAndTheCapOnHalfOpenHandshakesExpireLinks() throws IOException {
    Node a = node(LinkTestNodes.L_H1);
    try (RawClient silent = new RawClient(a.port)) {
      await(() -> a.halfOpen() == 1);
      nodes.advance(Duration.ofSeconds(11));
      new PeerJobs(a.context).reapStaleHandshakes();
      assertThat(silent.closedByNode()).isTrue();
    }
    assertThat(a.halfOpen()).isZero();

    List<RawClient> clients = new ArrayList<>();
    try {
      for (int i = 0; i <= ConnectionHandler.INBOUND_HALF_OPEN_PER_IPV4; i++) {
        clients.add(new RawClient(a.port));
      }
      assertThat(clients.get(0).closedByNode()).isTrue();
      await(() -> a.halfOpen() == ConnectionHandler.INBOUND_HALF_OPEN_PER_IPV4);
    } finally {
      for (RawClient client : clients) {
        client.close();
      }
    }
    await(() -> a.halfOpen() == 0 && a.links.links().isEmpty());
  }

  @Test
  void aFullWorkerQueueClosesTheLink() throws Exception {
    CountDownLatch release = new CountDownLatch(1);
    CountDownLatch inWorker = new CountDownLatch(1);
    Settings24 narrow = new Settings24();
    narrow.workers = 1;
    narrow.workerQueue = 1;
    Settings24 blocking = narrow;
    blocking.onKem =
        () -> {
          inWorker.countDown();
          awaitLatch(release);
        };
    Node b = nodes.node(narrow);
    // the dialer must not answer while links still wait at b, or b would close it as well
    CountDownLatch answer = new CountDownLatch(1);
    AtomicInteger dialerOperations = new AtomicInteger();
    Settings24 held = new Settings24();
    held.onKem =
        () -> {
          // the decapsulation, after the key pair of the hello
          if (dialerOperations.incrementAndGet() == 2) {
            awaitLatch(answer);
          }
        };
    Node a = nodes.node(held);
    try {
      a.dial(b);
      awaitLatch(inWorker);
      byte[] some = {FrameTypeV24.CLIENT_HELLO};
      try (RawClient waiting = new RawClient(b.port);
          RawClient refused = new RawClient(b.port)) {
        waiting.send(some);
        await(() -> b.links.waitingLinks() == 1);
        // the queue holds one link: the next one that needs a worker is closed
        refused.send(some);
        assertThat(refused.closedByNode()).isTrue();
      }
    } finally {
      release.countDown();
    }
    // the two clients are gone and their last tasks done
    await(() -> b.links.links().size() == 1);
    await(() -> b.links.waitingLinks() == 0);
    answer.countDown();
    b.awaitLink();
  }

  @Test
  void aReaderThatDoesNotReadCannotFillTheMemory() throws Exception {
    Settings24 small = new Settings24();
    // room for the handshake with its bundle, not for unread answers without end
    small.writeQueueBytes = 64 * 1024;
    small.sendBuffer = 4096;
    Node a = nodes.node(small);

    try (RawClient client = new RawClient(a.port, 4096)) {
      EstablishedV24 session = nodes.lightClient(client, List.of());
      LinkV24 link = a.awaitLink();
      ByteArrayOutputStream pings = new ByteArrayOutputStream();
      for (int i = 0; i < 1000; i++) {
        pings.writeBytes(session.seal(FrameTypeV24.PING, new byte[0]));
      }
      AtomicInteger most = new AtomicInteger();
      try {
        // PONGs that nobody reads pile up until the node gives the link up
        while (link.isEstablished()) {
          client.send(pings.toByteArray());
          most.accumulateAndGet(link.queuedBytes(), Math::max);
          pings.reset();
          for (int i = 0; i < 1000; i++) {
            pings.writeBytes(session.seal(FrameTypeV24.PING, new byte[0]));
          }
        }
      } catch (IOException e) {
        // closed by the node while writing
      }
      await(() -> a.links.links().isEmpty());
      assertThat(most.get()).isLessThanOrEqualTo(64 * 1024);
    }
  }

  @Test
  void bytesInPiecesAndCoalescedFramesAreReadAlike() throws Exception {
    Node a = node(LinkTestNodes.L_H1);

    try (RawClient client = new RawClient(a.port)) {
      nodes.lightClient(
          client, List.of(FrameTypeV24.PING, FrameTypeV24.PING, FrameTypeV24.PING), true);
      LinkV24 link = a.awaitLink();
      await(() -> link.pingsReceived() == 3);
      assertThat(link.peerFingerprint()).isEmpty();
    }
    await(() -> a.links.links().isEmpty());
  }

  @Test
  void aThrowableInAWorkerClosesOnlyThatLink() {
    AtomicBoolean fail = new AtomicBoolean();
    Settings24 settings = new Settings24();
    settings.nonces =
        () -> {
          if (fail.getAndSet(false)) {
            throw new AssertionError("test");
          }
          return new byte[32];
        };
    Node a = nodes.node(settings);
    Node b = node(LinkTestNodes.L_H1);
    Node c = node(LinkTestNodes.L_H1);
    a.dial(b);
    LinkV24 healthy = a.awaitLink();

    fail.set(true);
    Peer failing = a.dial(c);

    await(() -> failing.linkV24 == null && !failing.isConnecting);
    await(() -> c.links.links().isEmpty());
    // the peer is released a moment before its link leaves the set
    await(() -> a.links.links().equals(List.of(healthy)));
    a.redial(failing);
    await(() -> a.established().size() == 2);
  }

  @Test
  void aConnectionToOurselvesIsClosedAndThePeerRemoved() {
    Node a = node(LinkTestNodes.L_H1);

    Peer peer = a.dial(a);

    await(() -> a.links.links().isEmpty() && a.accepted.get() == 1);
    assertThat(a.context.getPeerList().snapshot()).doesNotContain(peer);
    assertThat(peer.linkV24).isNull();
    assertThat(peer.isConnecting).isFalse();
  }

  @Test
  void disconnectingThePeerClosesItsLink() {
    Node a = node(LinkTestNodes.L_H1);
    Node b = node(LinkTestNodes.L_H1);
    Peer peer = a.dial(b);
    LinkV24 dialed = a.awaitLink();
    b.awaitLink();

    peer.disconnect("test");

    assertThat(dialed.state()).isEqualTo(LinkV24.State.CLOSED);
    assertThat(peer.linkV24).isNull();
    await(() -> a.links.links().isEmpty() && b.links.links().isEmpty());
  }

  @Test
  void stoppingTheConnectionHandlerEndsTheWorkersAndTheTimer() {
    Settings24 settings = new Settings24();
    settings.tickMillis = 10;
    Node a = nodes.node(settings);
    Node b = node(LinkTestNodes.L_H1);
    b.dial(a);
    a.awaitLink();

    nodes.stopSelectorThread();

    await(a.links::isTerminated);
    assertThat(a.links.links()).isEmpty();
    assertThat(a.links.ready()).isFalse();
  }

  /**
   * The other side goes away after any number of bytes: nothing keeps a slot, a peer stays in no
   * state of a dial and the selector loop sees no exception.
   */
  @Test
  void aConnectionThatEndsAtAnyPointLeavesNothingBehind() throws Exception {
    Node a = node(LinkTestNodes.L_H1);
    Node b = node(LinkTestNodes.L_H1);
    try (Logged warnings = new Logged(Level.WARN, Log.class, LinkV24.class, LinksV24.class)) {
      // in each direction: nothing, within a header, and on through both flights and the bundles
      for (long limit : new long[] {0, 3, 100, 1700, 1800, 3000, 9000, 20_000, 45_000}) {
        for (boolean toAcceptor : new boolean[] {true, false}) {
          try (Cut cut = new Cut(b.port, toAcceptor, limit)) {
            Peer peer = new Peer("127.0.0.1", cut.port());
            a.context.getPeerList().add(peer);
            a.redial(peer);

            await(() -> cut.done() || a.established().size() == 1);
          }
          await(() -> a.links.links().isEmpty() && b.links.links().isEmpty() && b.halfOpen() == 0);
          for (Peer peer : a.context.getPeerList().snapshot()) {
            assertThat(peer.isConnecting).as("limit %s", limit).isFalse();
            assertThat(peer.linkV24).as("limit %s", limit).isNull();
          }
        }
      }
      assertThat(warnings.messages).isEmpty();
    }
  }

  private static void awaitLatch(CountDownLatch latch) {
    try {
      assertThat(latch.await(20, TimeUnit.SECONDS)).isTrue();
    } catch (InterruptedException e) {
      throw new IllegalStateException(e);
    }
  }

  /** A relay that ends both connections after a number of bytes in one direction. */
  private static final class Cut implements AutoCloseable {
    private final ServerSocket server = new ServerSocket();
    private final List<Socket> sockets = new CopyOnWriteArrayList<>();
    private volatile boolean done;

    Cut(int target, boolean toAcceptor, long limit) throws IOException {
      server.bind(new InetSocketAddress("127.0.0.1", 0));
      Thread relay =
          new Thread(
              () -> {
                try {
                  Socket in = server.accept();
                  Socket out = new Socket("127.0.0.1", target);
                  sockets.add(in);
                  sockets.add(out);
                  pipe(in, out, toAcceptor ? limit : Long.MAX_VALUE);
                  pipe(out, in, toAcceptor ? Long.MAX_VALUE : limit);
                } catch (IOException e) {
                  cut();
                }
              });
      relay.setDaemon(true);
      relay.start();
    }

    private void pipe(Socket from, Socket to, long limit) {
      Thread pipe =
          new Thread(
              () -> {
                byte[] buffer = new byte[1024];
                long left = limit;
                try {
                  InputStream in = from.getInputStream();
                  OutputStream out = to.getOutputStream();
                  while (left > 0) {
                    int read = in.read(buffer, 0, (int) Math.min(buffer.length, left));
                    if (read < 0) {
                      break;
                    }
                    out.write(buffer, 0, read);
                    left -= read;
                  }
                } catch (IOException e) {
                  // the other pipe closed the sockets
                }
                cut();
              });
      pipe.setDaemon(true);
      pipe.start();
    }

    private void cut() {
      for (Socket socket : sockets) {
        try {
          socket.close();
        } catch (IOException e) {
          throw new IllegalStateException(e);
        }
      }
      done = true;
    }

    int port() {
      return server.getLocalPort();
    }

    boolean done() {
      return done;
    }

    @Override
    public void close() throws IOException {
      cut();
      server.close();
    }
  }
}
