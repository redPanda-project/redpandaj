package im.redpanda.transport;

import static im.redpanda.transport.LinkTestNodes.await;
import static im.redpanda.transport.LinkTestNodes.inLinkMethod;
import static im.redpanda.transport.LinkTestNodes.keyOf;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import im.redpanda.ops.SourceRateLimiter;
import im.redpanda.transport.LinkTestNodes.Node;
import im.redpanda.transport.LinkTestNodes.RawClient;
import im.redpanda.transport.LinkTestNodes.Settings24;
import im.redpanda.transport.v24.EstablishedV24;
import im.redpanda.transport.v24.FrameTypeV24;
import im.redpanda.transport.v24.HandshakeV24;
import im.redpanda.transport.v24.TestEnvironments;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.channels.CancelledKeyException;
import java.nio.channels.SelectionKey;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.security.GeneralSecurityException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/** The queues, tasks and timer of a protocol-24 link. */
class LinksV24QueueTest {

  @RegisterExtension final ClosedHandlers handlers = new ClosedHandlers();

  private final LinkTestNodes nodes = new LinkTestNodes();

  /** Holds a worker of a node until released. */
  private static final class Gate {
    final AtomicBoolean closed = new AtomicBoolean();
    final CountDownLatch reached = new CountDownLatch(1);
    private final CountDownLatch release = new CountDownLatch(1);

    void pass() {
      if (closed.get()) {
        reached.countDown();
        try {
          assertThat(release.await(20, TimeUnit.SECONDS)).isTrue();
        } catch (InterruptedException e) {
          throw new IllegalStateException(e);
        }
      }
    }

    void awaitReached() throws InterruptedException {
      assertThat(reached.await(20, TimeUnit.SECONDS)).isTrue();
    }

    void open() {
      closed.set(false);
      release.countDown();
    }
  }

  private final Gate gate = new Gate();

  @AfterEach
  void tearDown() {
    gate.open();
    nodes.close();
  }

  private Node gatedNode() {
    Settings24 settings = new Settings24();
    settings.workers = 1;
    settings.ownWorkers = 1;
    settings.onKem = gate::pass;
    return nodes.node(settings);
  }

  private static void pause() throws InterruptedException {
    Thread.sleep(200);
  }

  @Test
  void aLinkDoesNotReadOnWhileItsBytesAreProcessed() throws Exception {
    gate.closed.set(true);
    Node a = gatedNode();
    Node b = nodes.node();
    b.dial(a);
    gate.awaitReached();
    LinkV24 link = a.links.links().get(0);

    assertThat(keyOf(link).interestOps() & SelectionKey.OP_READ).isZero();

    gate.open();
    a.awaitLink();
    await(() -> (keyOf(link).interestOps() & SelectionKey.OP_READ) != 0);
  }

  @Test
  void aSlowReaderGetsEveryAnswerInOrder() throws Exception {
    Settings24 small = new Settings24();
    small.sendBuffer = 4096;
    // the queue is filled with answers to PINGs
    small.pingBurst = Integer.MAX_VALUE;
    Node a = nodes.node(small);

    try (RawClient client = new RawClient(a.port, 4096)) {
      EstablishedV24 session = nodes.lightClient(client, List.of());
      LinkV24 link = a.awaitLink();
      client.send(pings(session, 3000));
      await(() -> link.queuedBytes() > 0);

      // more answers are written while the queue drains
      AtomicReference<Exception> failed = new AtomicReference<>();
      Thread sender =
          new Thread(
              () -> {
                try {
                  for (int i = 0; i < 500; i++) {
                    client.send(pings(session, 10));
                  }
                } catch (IOException | GeneralSecurityException e) {
                  failed.set(e);
                }
              });
      sender.start();
      for (int pongs = 0; pongs < 8000; ) {
        if (session.receive(client.next(session::accepts, session.minimumLength())).kind()
            == EstablishedV24.Kind.PONG) {
          pongs++;
        }
      }
      sender.join();

      assertThat(failed.get()).isNull();
      await(() -> link.queuedBytes() == 0);
      await(() -> (keyOf(link).interestOps() & SelectionKey.OP_WRITE) == 0);
      assertThat(link.isEstablished()).isTrue();
    }
  }

  private static byte[] pings(EstablishedV24 session, int count) throws GeneralSecurityException {
    ByteArrayOutputStream pings = new ByteArrayOutputStream();
    for (int i = 0; i < count; i++) {
      pings.writeBytes(session.seal(FrameTypeV24.PING, new byte[0]));
    }
    return pings.toByteArray();
  }

  /** The PING each side sends at the start, answered. */
  private static void awaitFirstPings(LinkV24 dialed, LinkV24 accepted) {
    await(() -> dialed.pingsReceived() == 1 && accepted.pongsReceived() == 1);
    await(() -> accepted.pingsReceived() == 1 && dialed.pongsReceived() == 1);
  }

  @Test
  void aPingWaitsForTheRunningTaskOfItsLink() throws Exception {
    Settings24 settings = new Settings24();
    settings.onClock =
        () -> {
          if (inLinkMethod("traffic") && !inLinkMethod("establish")) {
            gate.pass();
          }
        };
    Node a = nodes.node(settings);
    Node b = nodes.node();
    a.dial(b);
    LinkV24 dialed = a.awaitLink();
    LinkV24 accepted = b.awaitLink();
    awaitFirstPings(dialed, accepted);

    gate.closed.set(true);
    nodes.advance(Duration.ofSeconds(2));
    a.links.tick();
    // the task with the PONG of this PING stays
    gate.awaitReached();
    nodes.advance(Duration.ofSeconds(2));
    a.links.tick();
    pause();
    assertThat(accepted.pingsReceived()).isEqualTo(2);

    gate.open();
    await(() -> accepted.pingsReceived() == 3);
  }

  @Test
  void onlyOnePingWaitsForABusyWorker() throws Exception {
    Node a = gatedNode();
    Node b = nodes.node();
    Node c = nodes.node();
    a.dial(b);
    LinkV24 dialed = a.awaitLink();
    LinkV24 accepted = b.awaitLink();
    awaitFirstPings(dialed, accepted);

    gate.closed.set(true);
    a.dial(c);
    gate.awaitReached();
    nodes.advance(Duration.ofSeconds(2));
    a.links.tick();
    a.links.tick();
    a.links.tick();
    gate.open();

    await(() -> accepted.pingsReceived() >= 2);
    pause();
    assertThat(accepted.pingsReceived()).isEqualTo(2);
  }

  @Test
  void aPingIsSentOnlyAfterSilenceAndNotAgainAtOnce() throws Exception {
    Node a = nodes.node();
    Node b = gatedNode();
    Node c = nodes.node();
    a.dial(b);
    LinkV24 dialed = a.awaitLink();
    LinkV24 accepted = b.awaitLink();
    awaitFirstPings(dialed, accepted);

    gate.closed.set(true);
    // a dialled link of b holds the worker that also serves the established ones
    b.dial(c);
    gate.awaitReached();
    nodes.advance(Duration.ofSeconds(2));
    a.links.tick();
    pause();
    // unanswered, but sent just now
    a.links.tick();
    pause();
    nodes.advance(Duration.ofSeconds(5));
    gate.open();
    await(() -> dialed.pongsReceived() == 2);
    // the PONG has just come, although the PING is old
    a.links.tick();
    pause();

    assertThat(accepted.pingsReceived()).isEqualTo(2);
  }

  @Test
  void aKeyCancelledByAnotherThreadClosesTheLinkQuietly() {
    Node a = nodes.node();
    Node b = nodes.node();
    a.dial(b);
    LinkV24 dialed = a.awaitLink();
    SelectionKey key = keyOf(dialed);
    key.cancel();

    dialed.onSelected(key);

    assertThat(dialed.state()).isEqualTo(LinkV24.State.CLOSED);
  }

  @Test
  void theKeysOfAClosedLinkAreErased() {
    Node a = nodes.node();
    Node b = nodes.node();
    a.dial(b);
    LinkV24 dialed = a.awaitLink();
    LinkV24 accepted = b.awaitLink();
    await(() -> dialed.pingsReceived() == 1 && accepted.pongsReceived() == 1);
    EstablishedV24 keys = keys(dialed);
    assertThat(keys.maySend()).isTrue();

    dialed.close("test");

    await(() -> !keys.maySend());
  }

  private static EstablishedV24 keys(LinkV24 link) {
    try {
      var field = LinkV24.class.getDeclaredField("established");
      field.setAccessible(true);
      return (EstablishedV24) field.get(link);
    } catch (ReflectiveOperationException e) {
      throw new IllegalStateException(e);
    }
  }

  /** A light client that has read the node's flight and not sent its own last one. */
  private final class HeldClient implements AutoCloseable {
    final RawClient client;
    final HandshakeV24 handshake;
    final List<byte[]> last = new ArrayList<>();

    HeldClient(Node node) throws Exception {
      client = new RawClient(node.port);
      handshake =
          HandshakeV24.lightClient(
              TestEnvironments.environment(
                  nodes.speakers.verifier(), () -> new byte[32], () -> {}, LinkTestNodes.L_H1));
    }

    void sendHello() throws Exception {
      for (byte[] frame : handshake.start()) {
        client.send(frame);
      }
    }

    void readTheFlight() throws Exception {
      while (handshake.established().isEmpty()) {
        List<byte[]> send =
            handshake.receive(client.next(handshake::accepts, handshake::minimumLength));
        if (handshake.established().isPresent()) {
          last.addAll(send);
        } else {
          for (byte[] frame : send) {
            client.send(frame);
          }
        }
      }
    }

    @Override
    public void close() throws IOException {
      client.close();
    }
  }

  private static HandshakeV24 handshakeOf(LinkV24 link) {
    try {
      var field = LinkV24.class.getDeclaredField("handshake");
      field.setAccessible(true);
      return (HandshakeV24) field.get(link);
    } catch (ReflectiveOperationException e) {
      throw new IllegalStateException(e);
    }
  }

  /** The keys of a handshake are erased when it is aborted, and then its link drops it. */
  private static void awaitErased(LinkV24 link, HandshakeV24 handshake) {
    await(() -> handshakeOf(link) == null);
    assertThat(stateOf(handshake)).isEqualTo("FAILED");
  }

  private static String stateOf(HandshakeV24 handshake) {
    try {
      var field = HandshakeV24.class.getDeclaredField("state");
      field.setAccessible(true);
      return field.get(handshake).toString();
    } catch (ReflectiveOperationException e) {
      throw new IllegalStateException(e);
    }
  }

  private static LinkV24 linkFrom(Node node, RawClient client) {
    return node.links.links().stream()
        .filter(link -> keyOf(link).channel() instanceof SocketChannel)
        .filter(
            link ->
                ((SocketChannel) keyOf(link).channel()).socket().getPort()
                    == client.socket.getLocalPort())
        .findFirst()
        .orElseThrow();
  }

  @Test
  void aDeadlineWhileATaskWaitsForAWorkerErasesTheKeys() throws Exception {
    Node a = gatedNode();
    try (HeldClient held = new HeldClient(a);
        HeldClient other = new HeldClient(a)) {
      held.sendHello();
      held.readTheFlight();
      LinkV24 link = linkFrom(a, held.client);
      HandshakeV24 handshake = handshakeOf(link);
      gate.closed.set(true);
      other.sendHello();
      gate.awaitReached();
      held.client.send(held.last.get(0));
      await(() -> a.links.waitingLinks() == 1);

      assertThat(link.expire()).isTrue();
      gate.open();

      awaitErased(link, handshake);
    }
  }

  @Test
  void aDeadlineAfterTheTaskOfALinkErasesTheKeys() throws Exception {
    Node a = nodes.node();
    try (HeldClient held = new HeldClient(a)) {
      held.sendHello();
      held.readTheFlight();
      LinkV24 link = linkFrom(a, held.client);
      HandshakeV24 handshake = handshakeOf(link);
      // a part of the last frame: its task runs and leaves the handshake open
      held.client.send(new byte[] {held.last.get(0)[0]});
      await(() -> (keyOf(link).interestOps() & SelectionKey.OP_READ) != 0);

      assertThat(link.expire()).isTrue();

      awaitErased(link, handshake);
    }
  }

  @Test
  void aDeadlineWhileATaskOfTheLinkRunsErasesTheKeys() throws Exception {
    Node a = gatedNode();
    try (HeldClient held = new HeldClient(a)) {
      gate.closed.set(true);
      held.sendHello();
      gate.awaitReached();
      LinkV24 link = a.links.links().get(0);
      HandshakeV24 handshake = handshakeOf(link);

      assertThat(link.expire()).isTrue();
      gate.open();

      awaitErased(link, handshake);
    }
  }

  @Test
  void aTaskRefusedByStoppedWorkersErasesTheKeysAtOnce() throws Exception {
    Node a = gatedNode();
    try (HeldClient held = new HeldClient(a)) {
      held.sendHello();
      held.readTheFlight();
      LinkV24 link = linkFrom(a, held.client);
      HandshakeV24 handshake = handshakeOf(link);
      await(() -> (keyOf(link).interestOps() & SelectionKey.OP_READ) != 0);
      var workers = LinksV24.class.getDeclaredField("workers");
      workers.setAccessible(true);
      ((ExecutorService) workers.get(a.links)).shutdown();

      assertThat(link.expire()).isTrue();

      awaitErased(link, handshake);
    }
  }

  @Test
  void aLinkClosedBeforeItsAdmissionKeepsNoSlot() throws IOException {
    Node a = nodes.node();
    ConnectionHandler closing =
        handlers.add(
            new ConnectionHandler(
                a.context, false, new SourceRateLimiter(10, 10, 16, System::nanoTime)) {
              @Override
              boolean admitHalfOpen(
                  InetAddress source, HalfOpenConnection link, boolean budgetFull) {
                ((LinkV24) link).close("stopped meanwhile");
                return super.admitHalfOpen(source, link, budgetFull);
              }
            });
    LinksV24 links = linksOf(a, closing);

    try (Accepted accepted = new Accepted()) {
      assertThatThrownBy(
              () -> links.accept(accepted.channel, InetAddress.getLoopbackAddress(), false))
          .isInstanceOf(IOException.class);

      assertThat(closing.halfOpenCount()).isZero();
      assertThat(links.links()).isEmpty();
    } finally {
      links.stop();
    }
  }

  @Test
  void aNodeThatStopsDuringAnAcceptDoesNotTakeTheConnection() throws IOException {
    Node a = nodes.node();
    AtomicReference<LinksV24> links = new AtomicReference<>();
    ConnectionHandler stopping =
        handlers.add(
            new ConnectionHandler(
                a.context, false, new SourceRateLimiter(10, 10, 16, System::nanoTime)) {
              @Override
              boolean admitHalfOpen(
                  InetAddress source, HalfOpenConnection link, boolean budgetFull) {
                boolean gaveWay = super.admitHalfOpen(source, link, budgetFull);
                links.get().stop();
                return gaveWay;
              }
            });
    links.set(linksOf(a, stopping));

    try (Accepted accepted = new Accepted()) {
      assertThat(links.get().accept(accepted.channel, InetAddress.getLoopbackAddress(), false))
          .isFalse();

      assertThat(stopping.halfOpenCount()).isZero();
      assertThat(links.get().links()).isEmpty();
    }
  }

  @Test
  void anErrorForOneLinkDoesNotEndTheTimer() throws Exception {
    Node a = nodes.node();
    AtomicBoolean fail = new AtomicBoolean();
    ConnectionHandler failing =
        handlers.add(
            new ConnectionHandler(
                a.context, false, new SourceRateLimiter(10, 10, 16, System::nanoTime)) {
              @Override
              void releaseHalfOpen(HalfOpenConnection link) {
                super.releaseHalfOpen(link);
                if (fail.compareAndSet(true, false)) {
                  throw new AssertionError("injected");
                }
              }
            });
    AtomicLong offset = new AtomicLong();
    LinksV24 links = linksOf(a, failing, () -> System.nanoTime() + offset.get());
    Thread serving = new Thread(failing::serveSelector);
    serving.start();

    try (Accepted accepted = new Accepted()) {
      assertThat(links.accept(accepted.channel, InetAddress.getLoopbackAddress(), false)).isTrue();
      EstablishedV24 session = nodes.lightClient(new RawClient(accepted.client()), List.of());
      await(() -> links.links().stream().anyMatch(LinkV24::isEstablished));
      assertThat(session).isNotNull();

      // the link has had no PONG for too long: the tick closes it, and that fails
      offset.addAndGet(Duration.ofSeconds(66).toNanos());
      fail.set(true);

      assertThatCode(links::tick).doesNotThrowAnyException();
      assertThat(fail).isFalse();
    } finally {
      links.stop();
      failing.selector.close();
    }
    serving.join(10_000);
    assertThat(serving.isAlive()).isFalse();
  }

  @Test
  void aSelectorThreadThatDiesStopsTheLinks() {
    Node a = nodes.node();
    BlockingQueue<Peer> original = a.handler.doneRead;
    a.handler.doneRead =
        new LinkedBlockingQueue<>() {
          @Override
          public Peer poll() {
            throw new AssertionError("injected");
          }
        };
    try {
      a.handler.selector.wakeup();

      await(a.links::isTerminated);
    } finally {
      a.handler.doneRead = original;
    }
    assertThat(a.links.ready()).isFalse();
    assertThat(nodes.takeRestarts()).isOne();
  }

  @Test
  void theWorkerThreadsRunFromTheStart() {
    Settings24 settings = new Settings24();
    settings.workers = 3;

    assertThat(nodes.node(settings).links.workerThreads()).isEqualTo(3);
  }

  @Test
  void aLinkThatCannotBeRegisteredLeavesNothingBehind() throws IOException {
    nodes.node();
    Node b = nodes.node();
    // while its thread is held out of select, the selector keeps a cancelled key, which makes the
    // next register fail
    b.handler.selectorLock.lock();

    try (Accepted accepted = new Accepted()) {
      b.handler.selector.wakeup();
      await(() -> b.handler.selectorLock.hasQueuedThread(b.handler));
      accepted.channel.configureBlocking(false);
      accepted.channel.register(b.handler.selector, 0).cancel();

      assertThatThrownBy(
              () -> b.links.accept(accepted.channel, InetAddress.getLoopbackAddress(), false))
          .isInstanceOf(CancelledKeyException.class);

      assertThat(b.links.links()).isEmpty();
      assertThat(b.halfOpen()).isZero();
    } finally {
      b.handler.selectorLock.unlock();
    }
  }

  @Test
  void theTimerOfTheLinksEndsAHandshakeAfterTenSeconds() throws IOException {
    Node a = nodes.node();
    try (RawClient silent = new RawClient(a.port)) {
      await(() -> a.halfOpen() == 1);
      nodes.advance(Duration.ofSeconds(9));
      a.links.tick();
      assertThat(a.halfOpen()).isOne();

      nodes.advance(Duration.ofSeconds(2));
      a.links.tick();

      assertThat(a.halfOpen()).isZero();
      assertThat(silent.closedByNode()).isTrue();
    }
  }

  private LinksV24 linksOf(Node node, ConnectionHandler handler) {
    return linksOf(node, handler, System::nanoTime);
  }

  /** Links without a timer. */
  private LinksV24 linksOf(Node node, ConnectionHandler handler, LongSupplier nanoClock) {
    LinksV24.Config standard = LinksV24.Config.standard();
    return new LinksV24(
        node.context,
        handler,
        () ->
            Optional.of(
                TestEnvironments.environment(
                    nodes.speakers.verifier(), () -> new byte[32], () -> {}, LinkTestNodes.L_H1)),
        () -> Optional.of(node.speaker),
        new LinksV24.Config(
            standard.workers(),
            standard.ownWorkers(),
            standard.clientWorkers(),
            standard.writeQueueBytes(),
            0,
            standard.pingAfterMillis(),
            standard.pongTimeoutMillis(),
            standard.pingBurst()),
        nanoClock);
  }

  /** A connection as the server socket of a node would hand it over. */
  private static final class Accepted implements AutoCloseable {
    private final SocketChannel client;
    final SocketChannel channel;

    /** The other end of the connection. */
    Socket client() {
      return client.socket();
    }

    Accepted() throws IOException {
      try (ServerSocketChannel listening = ServerSocketChannel.open()) {
        listening.bind(new InetSocketAddress("127.0.0.1", 0));
        client = SocketChannel.open(listening.getLocalAddress());
        channel = listening.accept();
      }
    }

    @Override
    public void close() throws IOException {
      channel.close();
      client.close();
    }
  }
}
