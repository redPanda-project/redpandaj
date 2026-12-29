package im.redpanda.transport;

import static com.google.protobuf.ByteString.copyFrom;
import static im.redpanda.transport.LinkTestNodes.await;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import im.redpanda.dht.DhtRecordV24;
import im.redpanda.dht.TestRecords;
import im.redpanda.identity.NodeId;
import im.redpanda.mailbox.HeldUpStore;
import im.redpanda.mailbox.OutboundService;
import im.redpanda.mailbox.OutboundStore;
import im.redpanda.outbound.v1.FetchResponse;
import im.redpanda.outbound.v1.Status;
import im.redpanda.proto.FlaschenpostPut;
import im.redpanda.proto.JobAck;
import im.redpanda.proto.KademliaGet;
import im.redpanda.proto.KademliaIdProto;
import im.redpanda.proto.KademliaStore;
import im.redpanda.transport.LinkTestNodes.Logged;
import im.redpanda.transport.LinkTestNodes.Node;
import im.redpanda.transport.LinkTestNodes.RawClient;
import im.redpanda.transport.LinkTestNodes.Settings24;
import im.redpanda.transport.v24.CommandV24;
import im.redpanda.transport.v24.EstablishedV24;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;
import org.apache.logging.log4j.Level;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The commands a protocol-24 link carries, over real sockets. */
class LinksV24CommandsTest {

  private static final byte FETCH_REQ = CommandV24.OUTBOUND_FETCH_REQ.type();
  private static final byte FETCH_RES = CommandV24.OUTBOUND_FETCH_RES.type();

  private static final CommandV24 ANSWER = CommandV24.KADEMLIA_GET_ANSWER;

  private final LinkTestNodes nodes = new LinkTestNodes();
  private final CountDownLatch release = new CountDownLatch(1);

  @AfterEach
  void tearDown() {
    release.countDown();
    nodes.close();
  }

  private Node node() {
    return node(new Settings24());
  }

  private Node node(Settings24 settings) {
    Node node = nodes.node(settings);
    node.context.setOutboundService(new OutboundService(OutboundStore.inMemory(), node.context));
    return node;
  }

  private void block() {
    try {
      release.await(30, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  /** The next command the node sends; its PINGs and PONGs are passed over. */
  private static EstablishedV24.Received nextCommand(RawClient client, EstablishedV24 session)
      throws IOException, GeneralSecurityException {
    while (true) {
      EstablishedV24.Received received =
          session.receive(client.next(session::accepts, session.minimumLength()));
      if (received.kind() == EstablishedV24.Kind.COMMAND) {
        return received;
      }
    }
  }

  @Test
  void aRequestOfALightClientReachesItsHandlerAndIsAnswered() throws Exception {
    Node a = node();
    try (RawClient client = new RawClient(a.port)) {
      EstablishedV24 session = nodes.lightClient(client, List.of());

      // no fields: a bad request, which the node says
      client.send(session.seal(FETCH_REQ, new byte[0]));

      EstablishedV24.Received response = nextCommand(client, session);
      assertThat(response.type()).isEqualTo(FETCH_RES);
      assertThat(FetchResponse.parseFrom(response.body()).getStatus())
          .isEqualTo(Status.BAD_REQUEST);
    }
  }

  @Test
  void aCommandSentAheadOfTheHandshakeEndRunsOnTheClientWorkers() throws Exception {
    Node a = node();
    List<String> threads = new CopyOnWriteArrayList<>();
    a.links
        .commands()
        .register(
            CommandV24.OUTBOUND_FETCH_REQ,
            null,
            request -> threads.add(Thread.currentThread().getName()));
    try (RawClient client = new RawClient(a.port)) {
      nodes.lightClient(client, List.of(FETCH_REQ, FETCH_REQ));

      await(() -> threads.size() == 2);
      assertThat(threads).allMatch(name -> name.startsWith("link24-client-"));
    }
  }

  @Test
  void aBodyThatCannotBeReadIsSkippedAndCounted() throws Exception {
    Node a = node();
    try (RawClient client = new RawClient(a.port)) {
      EstablishedV24 session = nodes.lightClient(client, List.of());
      LinkV24 link = a.awaitLink();

      client.send(session.seal(FETCH_REQ, new byte[] {0x7f}));
      // field 3, a varint of eleven bytes: protobuf takes it, the reading rule does not
      client.send(
          session.seal(
              FETCH_REQ,
              new byte[] {0x18, -128, -128, -128, -128, -128, -128, -128, -128, -128, -128, 0}));

      await(() -> link.commandsSkipped() == 2);
      client.send(session.seal(FETCH_REQ, new byte[0]));
      assertThat(nextCommand(client, session).type()).isEqualTo(FETCH_RES);
      assertThat(link.commandsSkipped()).isEqualTo(2);
    }
  }

  @Test
  void aRequestWithoutABodyThatHasOneIsSkipped() throws Exception {
    Node a = node();
    AtomicInteger run = new AtomicInteger();
    a.links
        .commands()
        .register(CommandV24.REQUEST_PEERLIST, null, request -> run.incrementAndGet());
    try (RawClient client = new RawClient(a.port)) {
      EstablishedV24 session = nodes.lightClient(client, List.of());
      LinkV24 link = a.awaitLink();

      client.send(session.seal(CommandV24.REQUEST_PEERLIST.type(), new byte[1]));
      client.send(session.seal(CommandV24.REQUEST_PEERLIST.type(), new byte[0]));

      await(() -> run.get() == 1);
      assertThat(link.commandsSkipped()).isOne();
    }
  }

  @Test
  void aLightClientGetsNowhereWithTheCommandsOfNodes() throws Exception {
    Node a = node();
    AtomicInteger run = new AtomicInteger();
    List<CommandV24> ofNodes =
        List.of(CommandV24.values()).stream()
            .filter(command -> !command.allows(CommandV24.Direction.FROM_CLIENT))
            .toList();
    ofNodes.forEach(
        command -> a.links.commands().register(command, null, request -> run.incrementAndGet()));
    try (RawClient client = new RawClient(a.port)) {
      EstablishedV24 session = nodes.lightClient(client, List.of());
      LinkV24 link = a.awaitLink();

      for (CommandV24 command : ofNodes) {
        client.send(session.seal(command.type(), new byte[8]));
      }
      client.send(session.seal(FETCH_REQ, new byte[0]));

      assertThat(nextCommand(client, session).type()).isEqualTo(FETCH_RES);
      assertThat(run).hasValue(0);
      assertThat(link.isEstablished()).isTrue();
      assertThat(a.context.getPeerList().size()).isZero();
    }
  }

  @Test
  void aNodeStoresForAnotherAndAcknowledgesIt() throws Exception {
    Node a = node();
    Node b = node();
    List<Integer> acks = new CopyOnWriteArrayList<>();
    a.links
        .commands()
        .register(
            CommandV24.JOB_ACK,
            JobAck.getDefaultInstance(),
            request -> acks.add(jobId(request.body())));
    Peer peer = a.dial(b);
    a.awaitDialed(peer);
    await(() -> a.links.servicePeers().node(b.speaker.fingerprint()).isPresent());
    Peer other = a.links.servicePeers().node(b.speaker.fingerprint()).orElseThrow();
    DhtRecordV24 content = TestRecords.channelRecord();
    b.context.setSuiteRegistry(TestRecords.SUITES);

    assertThat(
            other.enqueueFrame(
                CommandV24.KADEMLIA_STORE.type(),
                KademliaStore.newBuilder()
                    .setJobId(77)
                    .setRecord(content.toProto())
                    .build()
                    .toByteArray()))
        .isTrue();

    await(() -> acks.equals(List.of(77)));
    assertThat(b.context.getKadStoreManager().get(content.getId(), content.signerId())).isNotNull();
  }

  private static int jobId(byte[] body) {
    try {
      return JobAck.parseFrom(body).getJobId();
    } catch (InvalidProtocolBufferException e) {
      throw new AssertionError(e);
    }
  }

  @Test
  void aCommandNotForTheOtherSideOrTooLongIsNotSent() throws Exception {
    Node a = node();
    try (RawClient client = new RawClient(a.port)) {
      EstablishedV24 session = nodes.lightClient(client, List.of());
      LinkV24 link = a.awaitLink();

      assertThat(link.send(CommandV24.KADEMLIA_STORE.type(), new byte[1])).isFalse();
      assertThat(link.send((byte) 0xFE, new byte[1])).isFalse();
      assertThat(link.send(FETCH_RES, new byte[CommandV24.OUTBOUND_FETCH_RES.maxLength()]))
          .isFalse();
      assertThat(link.send(FETCH_RES, new byte[] {9})).isTrue();

      assertThat(nextCommand(client, session).body()).containsExactly(9);
      assertThat(link.isEstablished()).isTrue();
      link.close("test");
      assertThat(link.send(FETCH_RES, new byte[1])).isFalse();
    }
  }

  @Test
  void aSlowReaderHoldsItsNextCommandsBackAndKeepsItsLink() throws Exception {
    Settings24 settings = new Settings24();
    settings.sendBuffer = 4096;
    Node a = node(settings);
    AtomicInteger run = new AtomicInteger();
    a.links
        .commands()
        .register(
            CommandV24.OUTBOUND_FETCH_REQ,
            null,
            request -> {
              run.incrementAndGet();
              request.answer().enqueueFrame(FETCH_RES, new byte[120 * 1024]);
            });
    try (RawClient client = new RawClient(a.port, 4096)) {
      EstablishedV24 session = nodes.lightClient(client, List.of());
      LinkV24 link = a.awaitLink();
      ByteArrayOutputStream requests = new ByteArrayOutputStream();
      for (int i = 0; i < 20; i++) {
        requests.writeBytes(session.seal(FETCH_REQ, new byte[0]));
      }

      client.send(requests.toByteArray());

      await(() -> run.get() >= 1 && link.backlog() > LinkV24.BACKPRESSURE_BYTES);
      Thread.sleep(200);
      // far fewer than 20: without holding back the link would be closed for its full queue
      int held = run.get();
      assertThat(held).isLessThan(20);
      assertThat(link.isEstablished()).isTrue();

      for (int i = 0; i < 20; i++) {
        assertThat(nextCommand(client, session).body()).hasSize(120 * 1024);
      }
      assertThat(run).hasValue(20);
      assertThat(link.isEstablished()).isTrue();
    }
  }

  @Test
  void aLightClientGivesItsThreadBackAfterEachCommand() throws Exception {
    Settings24 settings = new Settings24();
    settings.clientWorkers = 1;
    Node a = node(settings);
    List<Integer> order = new CopyOnWriteArrayList<>();
    CountDownLatch first = new CountDownLatch(1);
    a.links
        .commands()
        .register(
            CommandV24.OUTBOUND_FETCH_REQ,
            null,
            request -> {
              order.add((int) request.body()[0]);
              first.countDown();
              block();
            });
    try (RawClient one = new RawClient(a.port);
        RawClient two = new RawClient(a.port)) {
      EstablishedV24 sessionOne = nodes.lightClient(one, List.of());
      EstablishedV24 sessionTwo = nodes.lightClient(two, List.of());
      await(() -> a.established().size() == 2);
      ByteArrayOutputStream three = new ByteArrayOutputStream();
      for (int i = 0; i < 3; i++) {
        three.writeBytes(sessionOne.seal(FETCH_REQ, new byte[] {1}));
      }
      one.send(three.toByteArray());
      assertThat(first.await(10, TimeUnit.SECONDS)).isTrue();
      two.send(sessionTwo.seal(FETCH_REQ, new byte[] {2}));
      await(() -> a.links.waitingClientLinks() == 1);

      release.countDown();

      await(() -> order.size() == 4);
      assertThat(order).containsExactly(1, 2, 1, 1);
    }
  }

  @Test
  void blockedLightClientsDoNotDelayNodes() throws Exception {
    Settings24 settings = new Settings24();
    settings.workers = 1;
    settings.ownWorkers = 1;
    settings.clientWorkers = 2;
    Node a = node(settings);
    Node b = node();
    AtomicInteger blocked = new AtomicInteger();
    AtomicInteger ofNode = new AtomicInteger();
    a.links
        .commands()
        .register(
            CommandV24.OUTBOUND_FETCH_REQ,
            null,
            request -> {
              blocked.incrementAndGet();
              block();
            });
    a.links.commands().register(CommandV24.KADEMLIA_GET, null, request -> ofNode.incrementAndGet());
    Peer peer = b.dial(a);
    LinkV24 dialed = b.awaitDialed(peer);
    await(() -> a.established().size() == 1);
    LinkV24 accepted = a.established().get(0);
    try (RawClient one = new RawClient(a.port);
        RawClient two = new RawClient(a.port);
        RawClient three = new RawClient(a.port)) {
      for (RawClient client : List.of(one, two, three)) {
        EstablishedV24 session = nodes.lightClient(client, List.of());
        client.send(session.seal(FETCH_REQ, new byte[0]));
      }
      await(() -> blocked.get() == 2);

      long pongs = accepted.pongsReceived();
      nodes.advance(Duration.ofSeconds(2));
      a.links.tick();
      b.links.tick();
      assertThat(dialed.send(CommandV24.KADEMLIA_GET.type(), new byte[0])).isTrue();

      await(() -> accepted.pongsReceived() > pongs && ofNode.get() == 1);
      assertThat(blocked).hasValue(2);
      release.countDown();
      await(() -> blocked.get() == 3);
    }
  }

  @Test
  void aHandlerThatThrowsClosesOnlyItsLink() throws Exception {
    Node a = node();
    a.links
        .commands()
        .register(
            CommandV24.OUTBOUND_FETCH_REQ,
            null,
            request -> {
              throw new IllegalStateException("test");
            });
    try (RawClient failing = new RawClient(a.port);
        RawClient healthy = new RawClient(a.port)) {
      EstablishedV24 session = nodes.lightClient(failing, List.of());
      nodes.lightClient(healthy, List.of());
      await(() -> a.established().size() == 2);

      failing.send(session.seal(FETCH_REQ, new byte[0]));

      assertThat(failing.closedByNode()).isTrue();
      await(() -> a.established().size() == 1);
    }
  }

  /** Both nodes always have more waiting than a light client's link would take. */
  @Test
  void twoNodesThatAreBothBackedUpKeepReading() throws Exception {
    Node a = node();
    Node b = node();
    AtomicInteger ofA = new AtomicInteger();
    AtomicInteger ofB = new AtomicInteger();
    a.links.commands().register(ANSWER, null, request -> ofA.incrementAndGet());
    b.links.commands().register(ANSWER, null, request -> ofB.incrementAndGet());
    LinkV24 fromA = a.awaitDialed(a.dial(b));
    LinkV24 fromB = b.awaitLink();
    await(() -> fromA.servicePeer() != null && fromB.servicePeer() != null);
    AtomicBoolean stop = new AtomicBoolean();
    List<Thread> senders = new ArrayList<>();
    for (LinkV24 link : List.of(fromA, fromB)) {
      Thread sender =
          new Thread(
              () -> {
                while (!stop.get() && link.isEstablished()) {
                  if (link.backlog() < 150 * 1024) {
                    link.send(ANSWER.type(), new byte[60 * 1024]);
                  } else {
                    Thread.onSpinWait();
                  }
                }
              });
      sender.start();
      senders.add(sender);
    }
    try {
      await(() -> ofA.get() >= 200 && ofB.get() >= 200);
    } finally {
      stop.set(true);
      for (Thread sender : senders) {
        sender.join();
      }
    }
    assertThat(fromA.isEstablished()).isTrue();
    assertThat(fromB.isEstablished()).isTrue();
  }

  /** Small requests that are read at once, each answered with a large frame. */
  @Test
  void theAnswersOfPipelinedRequestsOfANodeGoOutOneByOne() throws Exception {
    Node a = node();
    Node b = node();
    AtomicInteger answers = new AtomicInteger();
    AtomicInteger run = new AtomicInteger();
    a.links.commands().register(ANSWER, null, request -> answers.incrementAndGet());
    b.links
        .commands()
        .register(
            CommandV24.KADEMLIA_GET,
            null,
            request -> {
              if (run.incrementAndGet() == 1) {
                block();
              }
              request.answer().enqueueFrame(ANSWER.type(), new byte[60 * 1024]);
            });
    LinkV24 fromA = a.awaitDialed(a.dial(b));
    LinkV24 fromB = b.awaitLink();
    await(() -> fromA.servicePeer() != null && fromB.servicePeer() != null);

    for (int i = 0; i < 21; i++) {
      assertThat(fromA.send(CommandV24.KADEMLIA_GET.type(), new byte[20])).isTrue();
    }
    // all of them are on the way while the first one is still running
    await(() -> run.get() == 1 && fromA.backlog() == 0);
    release.countDown();

    await(() -> answers.get() == 21 || !fromA.isEstablished());
    assertThat(answers).hasValue(21);
    assertThat(fromB.isEstablished()).isTrue();
  }

  /** The link closes while one command runs and others are held back behind it. */
  @Test
  void theLinkOfAClientThatLeavesWhileCommandsAreHeldBackComesToRest() throws Exception {
    Settings24 settings = new Settings24();
    settings.sendBuffer = 4096;
    Node a = node(settings);
    AtomicInteger run = new AtomicInteger();
    a.links
        .commands()
        .register(
            CommandV24.OUTBOUND_FETCH_REQ,
            null,
            request -> {
              if (run.incrementAndGet() == 2) {
                block();
              }
              request.answer().enqueueFrame(FETCH_RES, new byte[120 * 1024]);
            });
    LinkV24 link;
    try (RawClient client = new RawClient(a.port, 4096)) {
      EstablishedV24 session = nodes.lightClient(client, List.of());
      link = a.awaitLink();
      ByteArrayOutputStream requests = new ByteArrayOutputStream();
      for (int i = 0; i < 6; i++) {
        requests.writeBytes(session.seal(FETCH_REQ, new byte[0]));
      }
      client.send(requests.toByteArray());
      // the queue drains by one answer, and the next command runs
      assertThat(nextCommand(client, session).type()).isEqualTo(FETCH_RES);
      await(() -> run.get() == 2);
    }

    link.close("the client has left");
    release.countDown();

    await(() -> LinkTestNodes.idle(link));
    assertThat(run).hasValue(2);
    assertThat(LinkTestNodes.heldCommands(link)).isEmpty();
  }

  /**
   * The next command of a client waits while the answer to the one before is queued. The queue can
   * drain between the two looks at it, the one that holds the command back and the one that decides
   * whether to read on; the command runs then without waiting for further bytes.
   */
  @Test
  void aHeldBackCommandRunsWhenTheQueueDrainsBeforeTheLinkReadsOn() throws Exception {
    Settings24 settings = new Settings24();
    settings.sendBuffer = 4096;
    Node a = node(settings);
    CountDownLatch readingOn = new CountDownLatch(1);
    CountDownLatch drained = new CountDownLatch(1);
    AtomicInteger run = new AtomicInteger();
    a.links
        .commands()
        .register(
            CommandV24.OUTBOUND_FETCH_REQ,
            null,
            request -> {
              if (run.incrementAndGet() == 1) {
                beforeReadingOn(
                    a.established().get(0),
                    () -> {
                      readingOn.countDown();
                      awaitLatch(drained);
                    });
              }
              request.answer().enqueueFrame(FETCH_RES, new byte[120 * 1024]);
            });
    try (RawClient client = new RawClient(a.port, 4096)) {
      EstablishedV24 session = nodes.lightClient(client, List.of());
      LinkV24 link = a.awaitLink();
      ByteArrayOutputStream both = new ByteArrayOutputStream();
      both.writeBytes(session.seal(FETCH_REQ, new byte[0]));
      both.writeBytes(session.seal(FETCH_REQ, new byte[0]));
      client.send(both.toByteArray());
      assertThat(readingOn.await(10, TimeUnit.SECONDS)).isTrue();
      assertThat(run).hasValue(1);

      assertThat(nextCommand(client, session).type()).isEqualTo(FETCH_RES);
      await(() -> link.backlog() == 0);
      drained.countDown();

      assertThat(nextCommand(client, session).type()).isEqualTo(FETCH_RES);
    }
  }

  private static void awaitLatch(CountDownLatch latch) {
    try {
      assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
    } catch (InterruptedException e) {
      throw new IllegalStateException(e);
    }
  }

  /**
   * Runs {@code hook} once on the thread of the link when it next looks at its write queue on its
   * way back to reading while a command waits. To be called on that thread.
   */
  private static void beforeReadingOn(LinkV24 link, Runnable hook) {
    try {
      Field held = LinkV24.class.getDeclaredField("commands");
      held.setAccessible(true);
      Collection<?> commands = (Collection<?>) held.get(link);
      Field lock = LinkV24.class.getDeclaredField("writeLock");
      lock.setAccessible(true);
      lock.set(
          link,
          new ReentrantLock() {
            private boolean done;

            @Override
            public void lock() {
              if (!done && LinkTestNodes.inLinkMethod("readOn") && !commands.isEmpty()) {
                done = true;
                hook.run();
              }
              super.lock();
            }
          });
    } catch (ReflectiveOperationException e) {
      throw new IllegalStateException(e);
    }
  }

  @Test
  void theWriteQueueOfANodeHasALimit() {
    Settings24 settings = new Settings24();
    settings.writeQueueBytes = 16 * 1024;
    Node a = node(settings);
    Node b = node();
    AtomicInteger run = new AtomicInteger();
    a.links
        .commands()
        .register(
            CommandV24.KADEMLIA_GET,
            null,
            request -> {
              run.incrementAndGet();
              block();
            });
    LinkV24 fromB = b.awaitDialed(b.dial(a));
    LinkV24 link = a.awaitLink();
    await(() -> fromB.servicePeer() != null && link.servicePeer() != null);
    // while a handler runs nothing is sealed: all that is sent waits
    assertThat(fromB.send(CommandV24.KADEMLIA_GET.type(), new byte[20])).isTrue();
    await(() -> run.get() == 1);

    assertThat(link.send(ANSWER.type(), new byte[60 * 1024])).isTrue();
    int waiting = link.backlog();
    assertThat(waiting).isBetween(60 * 1024, 61 * 1024);
    assertThat(link.send(ANSWER.type(), new byte[1])).isFalse();

    assertThat(link.isEstablished()).isFalse();
    assertThat(link.backlog()).isZero();
  }

  @Test
  void theWriteQueueOfALightClientThatDoesNotReadHasALimit() throws Exception {
    Settings24 settings = new Settings24();
    settings.writeQueueBytes = 16 * 1024;
    settings.sendBuffer = 4096;
    Node a = node(settings);
    try (RawClient client = new RawClient(a.port, 4096)) {
      nodes.lightClient(client, List.of(CommandV24.PING.type()));
      LinkV24 link = a.awaitLink();
      await(() -> link.servicePeer() != null);

      assertThat(link.send(FETCH_RES, new byte[120 * 1024])).isTrue();
      assertThat(link.backlog()).isBetween(16 * 1024 + 1, 121 * 1024);
      assertThat(link.send(FETCH_RES, new byte[1])).isFalse();

      assertThat(link.isEstablished()).isFalse();
    }
  }

  @Test
  void aLightClientThatStillTakesItsDataIsNotClosedForAMissingPong() throws Exception {
    Settings24 settings = new Settings24();
    settings.sendBuffer = 4096;
    Node a = node(settings);
    a.links
        .commands()
        .register(
            CommandV24.OUTBOUND_FETCH_REQ,
            null,
            request -> request.answer().enqueueFrame(FETCH_RES, new byte[120 * 1024]));
    try (RawClient client = new RawClient(a.port, 4096)) {
      EstablishedV24 session = nodes.lightClient(client, List.of());
      LinkV24 link = a.awaitLink();
      client.send(session.seal(FETCH_REQ, new byte[0]));
      await(() -> link.backlog() > LinkV24.BACKPRESSURE_BYTES);
      awaitSteadyBacklog(link);

      nodes.advance(Duration.ofSeconds(40));
      int before = link.backlog();
      // reads a part of what waits, less than it takes to drain below the back-pressure limit
      byte[] part = client.socket.getInputStream().readNBytes(24 * 1024);
      client.reader.feed(part);
      await(() -> link.backlog() < before);
      awaitSteadyBacklog(link);
      assertThat(link.backlog()).isGreaterThan(LinkV24.BACKPRESSURE_BYTES);
      nodes.advance(Duration.ofSeconds(40));
      a.links.tick();

      // 80 s without a PONG, but 40 s since the socket took something
      assertThat(link.isEstablished()).isTrue();

      nodes.advance(Duration.ofSeconds(26));
      a.links.tick();
      assertThat(link.isEstablished()).isFalse();
    }
  }

  /** Waits until the socket takes nothing more. */
  private static void awaitSteadyBacklog(LinkV24 link) throws InterruptedException {
    int last = -1;
    while (link.backlog() != last) {
      last = link.backlog();
      Thread.sleep(100);
    }
  }

  @Test
  void anIdOfTheWrongLengthIsSkipped() throws Exception {
    Node a = node();
    Node b = node();
    LinkV24 fromB = b.awaitDialed(b.dial(a));
    LinkV24 link = a.awaitLink();
    await(() -> fromB.servicePeer() != null && link.servicePeer() != null);
    byte[] get =
        KademliaGet.newBuilder()
            .setJobId(1)
            .setSearchedId(KademliaIdProto.newBuilder().setKeyBytes(copyFrom(new byte[3])))
            .build()
            .toByteArray();

    try (Logged logged = new Logged(Level.WARN, CommandDispatcherV24.class)) {
      assertThat(fromB.send(CommandV24.KADEMLIA_GET.type(), get)).isTrue();

      await(() -> link.commandsSkipped() == 1 || !link.isEstablished());
      assertThat(link.isEstablished()).isTrue();
      assertThat(logged.messages).isEmpty();
    }
  }

  @Test
  void anotherRefusedValueIsWarnedAboutOnceWithItsTraceAndWithoutItsMessage() throws Exception {
    Node a = node();
    Node b = node();
    a.links
        .commands()
        .register(
            ANSWER,
            null,
            request -> {
              throw new IllegalArgumentException("secret bytes");
            });
    LinkV24 fromB = b.awaitDialed(b.dial(a));
    LinkV24 link = a.awaitLink();
    await(() -> fromB.servicePeer() != null && link.servicePeer() != null);

    try (Logged logged = new Logged(Level.WARN, CommandDispatcherV24.class)) {
      for (int i = 0; i < 2; i++) {
        assertThat(fromB.send(ANSWER.type(), new byte[1])).isTrue();
      }

      await(() -> link.commandsSkipped() == 2);
      assertThat(logged.messages).singleElement().asString().doesNotContain("secret");
      assertThat(logged.thrown)
          .singleElement()
          .satisfies(
              e -> {
                assertThat(e.getMessage()).doesNotContain("secret");
                assertThat(e.getStackTrace()[0].getClassName())
                    .contains(LinksV24CommandsTest.class.getSimpleName());
              });
      assertThat(link.isEstablished()).isTrue();
    }
  }

  @Test
  void severalThreadsSendOverOneLink() throws Exception {
    int threads = 8;
    int each = 500;
    Node a = node();
    Node b = node();
    List<ByteBuffer> received = new CopyOnWriteArrayList<>();
    b.links
        .commands()
        .register(ANSWER, null, request -> received.add(ByteBuffer.wrap(request.body())));
    LinkV24 link = a.awaitDialed(a.dial(b));
    await(() -> link.servicePeer() != null);
    List<Thread> senders = new ArrayList<>();
    for (int t = 0; t < threads; t++) {
      int id = t;
      Thread sender =
          new Thread(
              () -> {
                for (int i = 0; i < each; i++) {
                  link.send(ANSWER.type(), ByteBuffer.allocate(8).putInt(id).putInt(i).array());
                }
              });
      sender.start();
      senders.add(sender);
    }
    for (Thread sender : senders) {
      sender.join();
    }

    await(() -> received.size() == threads * each);
    int[] next = new int[threads];
    for (ByteBuffer body : received) {
      int id = body.getInt(0);
      assertThat(body.getInt(4)).isEqualTo(next[id]++);
    }
    await(() -> link.backlog() == 0);
    assertThat(link.isEstablished()).isTrue();
  }

  @Test
  void aFailedCommitEndsTheLinkAndNoLaterAnswerFollows(@TempDir Path dir) throws Exception {
    AtomicBoolean fail = new AtomicBoolean();
    OutboundStore store = HeldUpStore.failing(dir.resolve("o.mapdb"), fail, release);
    try {
      Node a = nodes.node(new Settings24());
      a.context.setOutboundService(new OutboundService(store, a.context));
      try (LightClientV24 client = new LightClientV24(nodes, a, NodeId.generateWithSimpleKey())) {
        assertThat(client.register()).isEqualTo(Status.OK);
        fail.set(true);
        client.send(CommandV24.FLASCHENPOST_PUT, put(client.ohId().toByteString()));
        // refused at once, but their answers wait behind the one of the deposit
        for (int i = 0; i < 50; i++) {
          client.send(CommandV24.FLASCHENPOST_PUT, put(copyFrom(new byte[3])));
        }
        assertThat(client.commandsUntilPong()).isEmpty();

        release.countDown();

        assertThatThrownBy(() -> client.next(CommandV24.FLASCHENPOST_PUT_RES))
            .isInstanceOf(IOException.class);
      }
    } finally {
      release.countDown();
      store.close();
    }
  }

  private static byte[] put(ByteString ohId) {
    return FlaschenpostPut.newBuilder()
        .setOhId(ohId)
        .setContent(ByteString.copyFromUtf8("hello"))
        .setWantResponse(true)
        .build()
        .toByteArray();
  }
}
