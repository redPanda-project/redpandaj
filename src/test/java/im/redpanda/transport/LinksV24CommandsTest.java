package im.redpanda.transport;

import static com.google.protobuf.ByteString.copyFrom;
import static im.redpanda.transport.LinkTestNodes.await;
import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.InvalidProtocolBufferException;
import im.redpanda.dht.KadContent;
import im.redpanda.identity.NodeId;
import im.redpanda.mailbox.OutboundService;
import im.redpanda.mailbox.OutboundStore;
import im.redpanda.outbound.v1.FetchResponse;
import im.redpanda.outbound.v1.Status;
import im.redpanda.proto.JobAck;
import im.redpanda.proto.KademliaStore;
import im.redpanda.transport.LinkTestNodes.Node;
import im.redpanda.transport.LinkTestNodes.RawClient;
import im.redpanda.transport.LinkTestNodes.Settings24;
import im.redpanda.transport.v24.CommandV24;
import im.redpanda.transport.v24.EstablishedV24;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.security.GeneralSecurityException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** The commands a protocol-24 link carries, over real sockets. */
class LinksV24CommandsTest {

  private static final byte FETCH_REQ = CommandV24.OUTBOUND_FETCH_REQ.type();
  private static final byte FETCH_RES = CommandV24.OUTBOUND_FETCH_RES.type();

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
    node.context.setOutboundService(new OutboundService(OutboundStore.inMemory()));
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
    NodeId author = NodeId.generateWithSimpleKey();
    KadContent content =
        new KadContent(System.currentTimeMillis(), author.exportPublic(), new byte[] {1});
    content.signWith(author);

    assertThat(
            other.enqueueFrame(
                CommandV24.KADEMLIA_STORE.type(),
                KademliaStore.newBuilder()
                    .setJobId(77)
                    .setTimestamp(content.getTimestamp())
                    .setPublicKey(copyFrom(content.getPubkey()))
                    .setContent(copyFrom(content.getContent()))
                    .setSignature(copyFrom(content.getSignature()))
                    .build()
                    .toByteArray()))
        .isTrue();

    await(() -> acks.equals(List.of(77)));
    assertThat(b.context.getKadStoreManager().get(content.getId())).isNotNull();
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
}
