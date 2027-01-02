package im.redpanda.transport;

import static im.redpanda.transport.LinkTestNodes.await;
import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import im.redpanda.core.TestNodePolicies;
import im.redpanda.crypto.identity.TestSpeakers;
import im.redpanda.crypto.policy.MemoryPolicyStore;
import im.redpanda.crypto.policy.TestPolicies;
import im.redpanda.crypto.policy.TestRoots;
import im.redpanda.dht.DhtRecordV24;
import im.redpanda.dht.KademliaCommandHandler;
import im.redpanda.dht.KademliaInsertJob;
import im.redpanda.dht.StoredRecord;
import im.redpanda.dht.TestRecords;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.NodeId;
import im.redpanda.identity.crypt.SecureRandoms;
import im.redpanda.mailbox.OhAnnounceJob;
import im.redpanda.mailbox.OhDht;
import im.redpanda.mailbox.OhId;
import im.redpanda.mailbox.OutboundService;
import im.redpanda.mailbox.OutboundService.DepositResult;
import im.redpanda.mailbox.OutboundStore;
import im.redpanda.mailbox.ReturnPathV24;
import im.redpanda.mailbox.RoutingAckSender;
import im.redpanda.outbound.v1.FetchResponse;
import im.redpanda.outbound.v1.FlaschenpostPutResponse;
import im.redpanda.outbound.v1.MailItem;
import im.redpanda.outbound.v1.RoutingAck;
import im.redpanda.outbound.v1.Status;
import im.redpanda.proto.FlaschenpostPut;
import im.redpanda.proto.KademliaGet;
import im.redpanda.proto.KademliaGetAnswer;
import im.redpanda.proto.KademliaIdProto;
import im.redpanda.proto.KademliaStore;
import im.redpanda.routing.RoutingDrops;
import im.redpanda.routing.graph.NodeConnectionPointsSeenJob;
import im.redpanda.transport.LinkTestNodes.Logged;
import im.redpanda.transport.LinkTestNodes.Node;
import im.redpanda.transport.LinkTestNodes.Settings24;
import im.redpanda.transport.v24.CommandV24;
import java.io.IOException;
import java.math.BigInteger;
import java.security.GeneralSecurityException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.logging.log4j.Level;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Mailbox, DHT and forwarding between protocol-24 nodes and their light clients. */
class LinksV24RoutingTest {

  private final LinkTestNodes nodes = new LinkTestNodes();

  @AfterEach
  void tearDown() {
    nodes.close();
  }

  private Node node(TestSpeakers.Node identity) {
    return node(identity, new Settings24());
  }

  private Node node(TestSpeakers.Node identity, Settings24 settings) {
    settings.own = identity;
    Node node = nodes.node(settings);
    OutboundService mailboxes = new OutboundService(OutboundStore.inMemory(), node.context);
    mailboxes.setOhRegisteredListener(
        ohId -> OhAnnounceJob.announceNewRegistration(node.context, ohId));
    node.context.setOutboundService(mailboxes);
    // return paths are read and checked against these, as in a started node
    node.context.setSuiteRegistry(TestPolicies.SUITES);
    node.context.setNodePolicy(
        TestNodePolicies.of(
            new TestPolicies(TestRoots.TESTNET).service(1, new MemoryPolicyStore())));
    return node;
  }

  /** Three nodes in a line: a - b - c. */
  private record Line(Node a, Node b, Node c) {}

  private Line line() {
    return line(true);
  }

  /**
   * A line in which b is closer to c than a is, or is not: without a node graph the way from a to c
   * goes through b in both cases.
   */
  private Line line(boolean middleCloser) {
    TestSpeakers.Node first = nodes.speakers.node();
    TestSpeakers.Node middle = nodes.speakers.node();
    TestSpeakers.Node last = nodes.speakers.node();
    while ((distance(middle, last).compareTo(distance(first, last)) < 0) != middleCloser) {
      first = nodes.speakers.node();
      middle = nodes.speakers.node();
    }
    Node a = node(first);
    Node b = node(middle);
    Node c = node(last);
    connect(a, b);
    connect(c, b);
    return new Line(a, b, c);
  }

  private static BigInteger distance(TestSpeakers.Node one, TestSpeakers.Node other) {
    return KademliaId.fromFingerprint(one.speaker().fingerprint())
        .getInt()
        .xor(KademliaId.fromFingerprint(other.speaker().fingerprint()).getInt());
  }

  /** Links two nodes and lets the link count for the DHT at once. */
  private void connect(Node from, Node to) {
    from.awaitDialed(from.dial(to));
    integrate(from, to);
    integrate(to, from);
  }

  private static void integrate(Node node, Node other) {
    await(() -> node.links.servicePeers().node(other.speaker.fingerprint()).isPresent());
    peerOf(node, other).connectedSince -= 60_000;
  }

  private static Peer peerOf(Node node, Node other) {
    return node.links.servicePeers().node(other.speaker.fingerprint()).orElseThrow();
  }

  private static void awaitAnnouncement(Node node, OhId ohId) {
    StoredRecord.Key key =
        OhDht.announceKey(node.context.getSuiteRegistry(), ohId, System.currentTimeMillis());
    await(() -> node.context.getKadStoreManager().get(key.location(), key.signer()) != null);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void aDepositAtOneNodeReachesTheMailboxAtAnother(boolean middleCloser) throws Exception {
    Line line = line(middleCloser);
    try (LightClientV24 receiver = client(line.c());
        LightClientV24 acks = client(line.b());
        LightClientV24 sender = client(line.a())) {
      assertThat(receiver.register()).isEqualTo(Status.OK);
      assertThat(receiver.subscribe()).isEqualTo(Status.OK);
      assertThat(acks.register()).isEqualTo(Status.OK);
      assertThat(acks.subscribe()).isEqualTo(Status.OK);
      // put: each host announces its mailbox to the nodes around it
      awaitAnnouncement(line.b(), receiver.ohId());
      awaitAnnouncement(line.c(), acks.ohId());
      byte[] content = SecureRandoms.randomBytes(2_000);
      ReturnPathV24 returnPath = returnPathTo(acks);

      sender.send(
          CommandV24.FLASCHENPOST_PUT,
          FlaschenpostPut.newBuilder()
              .setOhId(receiver.ohId().toByteString())
              .setContent(ByteString.copyFrom(content))
              .setReturnPath(ByteString.copyFrom(returnPath.serialize()))
              .setWantResponse(true)
              .build()
              .toByteArray());

      assertThat(
              FlaschenpostPutResponse.parseFrom(sender.next(CommandV24.FLASCHENPOST_PUT_RES))
                  .getStatus())
          .isEqualTo(Status.OK);
      // get: a asks b for the host, and b passes the deposit on to c
      assertThat(receiver.notification().getOhId()).isEqualTo(receiver.ohId().toByteString());
      FetchResponse fetched = receiver.fetch(10, 0);
      assertThat(fetched.getItemsList())
          .singleElement()
          .satisfies(item -> assertThat(item.getPayload().toByteArray()).isEqualTo(content));
      assertThat(receiver.ack(fetched.getNextCursor())).isEqualTo(Status.OK);
      assertThat(receiver.fetch(10, fetched.getNextCursor()).getItemsCount()).isZero();
      // the routing ack of c finds its way back
      acks.notification();
      assertThat(RoutingAck.parseFrom(acks.fetch(10, 0).getItems(0).getPayload()).getStatus())
          .isZero();
    }
  }

  /** A path without hops to the mailbox of this client, valid for an hour. */
  private static ReturnPathV24 returnPathTo(LightClientV24 client) {
    long now = System.currentTimeMillis() / 1000;
    return new ReturnPathV24(
        TestPolicies.SUITES.onion(TestPolicies.O_C1).orElseThrow(),
        now + 3600,
        client.ohId(),
        new byte[16],
        List.of());
  }

  private LightClientV24 client(Node node) throws IOException, GeneralSecurityException {
    return new LightClientV24(nodes, node, NodeId.generateWithSimpleKey());
  }

  @Test
  void aFullMailboxIsFetchedInPagesWithoutLossOrDuplicate() throws Exception {
    Node a = node(nodes.speakers.node());
    try (LightClientV24 client = client(a)) {
      assertThat(client.register()).isEqualTo(Status.OK);
      OutboundService mailboxes = a.context.getOutboundService();
      List<ByteString> deposited = new ArrayList<>();
      byte[] payload = SecureRandoms.randomBytes(50_000);
      DepositResult result;
      do {
        payload[0] = (byte) deposited.size();
        result = mailboxes.depositMessage(client.ohId(), payload);
        if (result == DepositResult.DEPOSITED) {
          deposited.add(ByteString.copyFrom(payload));
        }
      } while (result == DepositResult.DEPOSITED);
      assertThat(result).isEqualTo(DepositResult.QUOTA_EXCEEDED);
      assertThat(deposited).hasSizeGreaterThan(50);

      List<ByteString> fetched = new ArrayList<>();
      Set<ByteString> ids = new HashSet<>();
      long cursor = 0;
      int pages = 0;
      while (true) {
        byte[] bytes = client.fetchBytes(250, cursor);
        assertThat(bytes).hasSizeLessThanOrEqualTo(128 * 1024);
        FetchResponse page = FetchResponse.parseFrom(bytes);
        assertThat(page.getStatus()).isEqualTo(Status.OK);
        if (page.getItemsCount() == 0) {
          break;
        }
        for (MailItem item : page.getItemsList()) {
          fetched.add(item.getPayload());
          assertThat(ids.add(item.getMessageId())).isTrue();
        }
        assertThat(page.getNextCursor())
            .isEqualTo(page.getItems(page.getItemsCount() - 1).getSequenceId());
        cursor = page.getNextCursor();
        pages++;
      }

      assertThat(fetched).containsExactlyElementsOf(deposited);
      // two items of this size fit into an answer
      assertThat(pages).isEqualTo((deposited.size() + 1) / 2);
      assertThat(client.ack(cursor)).isEqualTo(Status.OK);
      assertThat(client.fetch(250, 0).getItemsCount()).isZero();
    }
  }

  @Test
  void twoConnectionsOfOneAppAndAReconnect() throws Exception {
    Node a = node(nodes.speakers.node());
    NodeId mailbox = NodeId.generateWithSimpleKey();
    OutboundService mailboxes = a.context.getOutboundService();
    try (LightClientV24 first = new LightClientV24(nodes, a, mailbox)) {
      assertThat(first.register()).isEqualTo(Status.OK);
      assertThat(first.subscribe()).isEqualTo(Status.OK);
      try (LightClientV24 second = new LightClientV24(nodes, a, mailbox)) {
        assertThat(second.subscribe()).isEqualTo(Status.OK);
        // answers go to the connection that asks
        assertThat(first.fetch(10, 0).getItemsCount()).isZero();
        assertThat(second.fetch(10, 0).getItemsCount()).isZero();
        // the connection that subscribed last is told
        mailboxes.depositMessage(second.ohId(), new byte[] {1});
        second.notification();
        assertThat(first.fetch(10, 0).getItemsCount()).isOne();
      }
      await(() -> a.established().size() == 1);
      // no notification is left for the one that is gone; subscribing again takes over
      assertThat(mailboxes.depositMessage(first.ohId(), new byte[] {2}))
          .isEqualTo(DepositResult.DEPOSITED);
      assertThat(first.subscribe()).isEqualTo(Status.OK);
      mailboxes.depositMessage(first.ohId(), new byte[] {3});
      first.notification();

      // a reconnect whose old connection closes afterwards
      try (LightClientV24 again = new LightClientV24(nodes, a, mailbox)) {
        assertThat(again.subscribe()).isEqualTo(Status.OK);
        first.close();
        await(() -> a.established().size() == 1);
        mailboxes.depositMessage(again.ohId(), new byte[] {4});
        again.notification();
        assertThat(again.fetch(10, 0).getItemsCount()).isEqualTo(4);
      }
    }
  }

  /** Sends a KADEMLIA_GET by hand and collects what comes back. */
  private static boolean has(Node node, StoredRecord record) {
    return node.context.getKadStoreManager().get(record.getId(), record.signerId()) != null;
  }

  private static List<KademliaGetAnswer> ask(Node from, Node to, StoredRecord record) {
    List<KademliaGetAnswer> answers = new CopyOnWriteArrayList<>();
    from.links
        .commands()
        .register(
            CommandV24.KADEMLIA_GET_ANSWER,
            KademliaGetAnswer.getDefaultInstance(),
            request -> answers.add(parsed(request.body())));
    byte[] get =
        KademliaGet.newBuilder()
            .setJobId(1)
            .setSearchedId(
                KademliaIdProto.newBuilder()
                    .setKeyBytes(ByteString.copyFrom(record.getId().getBytes())))
            .setSignerId(ByteString.copyFrom(record.signerId()))
            .build()
            .toByteArray();
    assertThat(peerOf(from, to).enqueueFrame(CommandV24.KADEMLIA_GET.type(), get)).isTrue();
    return answers;
  }

  private static KademliaGetAnswer parsed(byte[] body) {
    try {
      return KademliaGetAnswer.parseFrom(body);
    } catch (InvalidProtocolBufferException e) {
      throw new AssertionError(e);
    }
  }

  /** A record of any size, which only a sender can have: no receiver takes it. */
  private static StoredRecord oversized(int length) {
    DhtRecordV24 record = TestRecords.channelRecord();
    byte[] content = new byte[length];
    return new StoredRecord() {
      @Override
      public KademliaId getId() {
        return record.getId();
      }

      @Override
      public byte[] signerId() {
        return record.signerId();
      }

      @Override
      public long getTimestamp() {
        return record.getTimestamp();
      }

      @Override
      public byte[] getContent() {
        return content;
      }

      @Override
      public void writeTo(KademliaStore.Builder store) {
        store.setRecord(record.toProto().toBuilder().setContent(ByteString.copyFrom(content)));
      }

      @Override
      public void writeTo(KademliaGetAnswer.Builder answer) {
        answer.setRecord(record.toProto().toBuilder().setContent(ByteString.copyFrom(content)));
      }
    };
  }

  @Test
  void aNodeAnswersLaterWithWhatItHasFoundFurtherOn() {
    Line line = line();
    DhtRecordV24 content = TestRecords.channelRecord();
    line.c().context.getKadStoreManager().put(content);

    List<KademliaGetAnswer> answers = ask(line.a(), line.b(), content);

    // b waits for its search, which ends after some seconds
    await(() -> !answers.isEmpty());
    assertThat(answers.get(0).getAckId()).isOne();
    assertThat(answers.get(0).getRecord()).isEqualTo(content.toProto());
  }

  @Test
  void aRecordAboveTheFrameLimitIsNotSent() {
    Node a = node(nodes.speakers.node());
    Node b = node(nodes.speakers.node());
    connect(a, b);
    StoredRecord large = oversized(65_500);
    DhtRecordV24 small = TestRecords.channelRecord();
    b.context.getKadStoreManager().put(large);
    a.context.getKadStoreManager().put(small);
    try (Logged logged =
        new Logged(Level.DEBUG, KademliaCommandHandler.class, KademliaInsertJob.class)) {
      List<KademliaGetAnswer> answers = ask(a, b, large);
      new KademliaInsertJob(b.context, large).start();
      new KademliaInsertJob(a.context, small).start();

      for (String command : List.of("KADEMLIA_GET_ANSWER", "KADEMLIA_STORE")) {
        await(() -> logged.messages.stream().anyMatch(message -> message.startsWith(command)));
      }
      await(() -> has(b, small));
      assertThat(answers).isEmpty();
      assertThat(has(a, large)).isFalse();
      assertThat(peerOf(a, b).isConnected()).isTrue();
    }
  }

  /** The host of a mailbox is in no list: the deposit ends at the hop limit, with one answer. */
  @Test
  void aDepositForAHostThatCannotBeReachedEndsAndItsSenderIsTold() throws Exception {
    Node a = node(nodes.speakers.node());
    Node b = node(nodes.speakers.node());
    Node c = node(nodes.speakers.node());
    connect(a, b);
    connect(b, c);
    connect(c, a);
    OhId ohId = OhId.fromBytes(NodeId.generateWithSimpleKey().getKademliaId().getBytes());
    DhtRecordV24 announcement =
        OhDht.buildAnnounceRecord(
            a.context.getSuiteRegistry(), ohId, new KademliaId(), System.currentTimeMillis());
    for (Node node : List.of(a, b, c)) {
      node.context.getKadStoreManager().put(announcement);
    }
    try (LightClientV24 acks = client(a);
        LightClientV24 sender = client(a)) {
      assertThat(acks.register()).isEqualTo(Status.OK);
      assertThat(acks.subscribe()).isEqualTo(Status.OK);
      ReturnPathV24 returnPath = returnPathTo(acks);
      long dropped = hopLimitDrops(a, b, c);

      sender.send(
          CommandV24.FLASCHENPOST_PUT,
          FlaschenpostPut.newBuilder()
              .setOhId(ohId.toByteString())
              .setContent(ByteString.copyFrom(new byte[100]))
              .setReturnPath(ByteString.copyFrom(returnPath.serialize()))
              .build()
              .toByteArray());

      acks.notification();
      // the deposit ran to its hop limit, and no further
      assertThat(hopLimitDrops(a, b, c)).isEqualTo(dropped + 1);
      FetchResponse answers = acks.fetch(10, 0);
      assertThat(answers.getItemsCount()).isOne();
      assertThat(RoutingAck.parseFrom(answers.getItems(0).getPayload()).getStatus())
          .isEqualTo(RoutingAckSender.STATUS_HANDLE_EXPIRED);
    }
  }

  private static long hopLimitDrops(Node... nodes) {
    long drops = 0;
    for (Node node : nodes) {
      drops += RoutingDrops.FORWARD_HOP_LIMIT.count(node.context);
    }
    return drops;
  }

  /** Faster than the line to the other node takes them: what has no room is dropped and told. */
  @Test
  void depositsForASlowNeighbourAreStoredOrAnsweredAndTheLinkStays() throws Exception {
    Settings24 narrow = new Settings24();
    narrow.sendBuffer = 4096;
    Node a = node(nodes.speakers.node(), narrow);
    Node b = node(nodes.speakers.node());
    try (TestRelay relay = new TestRelay(a.port)) {
      relay.slowFromTarget(1_000_000);
      Peer toA = new Peer("127.0.0.1", relay.port());
      b.context.getPeerList().add(toA);
      b.redial(toA);
      b.awaitDialed(toA);
      integrate(a, b);
      integrate(b, a);
      LinkV24 link = a.awaitLink();
      try (LightClientV24 receiver = client(b);
          LightClientV24 acks = client(a);
          LightClientV24 sender = client(a)) {
        assertThat(receiver.register()).isEqualTo(Status.OK);
        assertThat(acks.register()).isEqualTo(Status.OK);
        awaitAnnouncement(a, receiver.ohId());
        awaitAnnouncement(b, acks.ohId());
        ReturnPathV24 returnPath = returnPathTo(acks);
        long dropped = RoutingDrops.FORWARD_NOT_QUEUED.count(a.context);
        int deposits = 12;

        for (int i = 0; i < deposits; i++) {
          sender.send(
              CommandV24.FLASCHENPOST_PUT,
              FlaschenpostPut.newBuilder()
                  .setOhId(receiver.ohId().toByteString())
                  .setContent(ByteString.copyFrom(new byte[60_000]))
                  .setReturnPath(ByteString.copyFrom(returnPath.serialize()))
                  .build()
                  .toByteArray());
        }

        List<MailItem> answers = new ArrayList<>();
        await(
            () -> {
              try {
                answers.clear();
                answers.addAll(acks.fetch(250, 0).getItemsList());
              } catch (Exception e) {
                throw new AssertionError(e);
              }
              return answers.size() >= deposits || !link.isEstablished();
            });
        assertThat(link.isEstablished()).isTrue();
        assertThat(answers).hasSize(deposits);
        List<Integer> statuses = new ArrayList<>();
        for (MailItem answer : answers) {
          statuses.add(RoutingAck.parseFrom(answer.getPayload()).getStatus());
        }
        long stored = statuses.stream().filter(s -> s == RoutingAckSender.STATUS_STORED).count();
        long expired =
            statuses.stream().filter(s -> s == RoutingAckSender.STATUS_HANDLE_EXPIRED).count();
        assertThat(stored).isPositive();
        assertThat(expired).isPositive();
        assertThat(stored + expired).isEqualTo(deposits);
        assertThat(RoutingDrops.FORWARD_NOT_QUEUED.count(a.context) - dropped).isEqualTo(expired);
        int fetched = 0;
        long cursor = 0;
        FetchResponse page;
        while ((page = receiver.fetch(250, cursor)).getItemsCount() > 0) {
          fetched += page.getItemsCount();
          cursor = page.getNextCursor();
        }
        assertThat(fetched).isEqualTo((int) stored);
      }
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void manyStoresAtOnceCloseNoLink(boolean hourlyRefresh) {
    Node a = node(nodes.speakers.node());
    Node b = node(nodes.speakers.node());
    connect(a, b);
    List<DhtRecordV24> records = new ArrayList<>();
    for (int i = 0; i < 3_000; i++) {
      // a secret each, and so a location each
      DhtRecordV24 content = TestRecords.mailboxRecord();
      records.add(content);
      a.context.getKadStoreManager().put(content);
    }
    LinkV24 link = a.established().get(0);
    long start = System.nanoTime();

    if (hourlyRefresh) {
      a.context.getKadStoreManager().maintain();
    } else {
      records.forEach(content -> new KademliaInsertJob(a.context, content).start());
    }

    await(() -> records.stream().allMatch(r -> has(b, r)));
    assertThat(link.isEstablished()).isTrue();
    if (hourlyRefresh) {
      // spread over time: 3000 starts, 2 ms apart
      assertThat(Duration.ofNanos(System.nanoTime() - start)).isGreaterThan(Duration.ofSeconds(5));
    }
  }

  @Test
  void aRecordReachesANodeThatLinksUpAfterTheJobHasStarted() throws InterruptedException {
    Node a = node(nodes.speakers.node());
    Node b = node(nodes.speakers.node());
    DhtRecordV24 content = TestRecords.channelRecord();
    KademliaInsertJob job = new KademliaInsertJob(a.context, content);
    job.start();
    // the job has its first candidates, none, before the link comes up
    await(() -> has(a, content));

    connect(a, b);

    await(() -> has(b, content));
    job.done();
  }

  @Test
  void aLightClientFeedsNeitherScoresNorGossip() throws Exception {
    Node a = node(nodes.speakers.node());
    Node b = node(nodes.speakers.node());
    connect(a, b);
    List<Peer> peers = a.context.getPeerList().snapshot();
    int knownNodes = a.context.getNodeStore().size();
    int vertices = a.context.getNodeStore().getNodeGraph().vertexSet().size();
    try (LightClientV24 client = client(a)) {
      assertThat(client.register()).isEqualTo(Status.OK);
      assertThat(client.subscribe()).isEqualTo(Status.OK);
      a.context.getOutboundService().depositMessage(client.ohId(), new byte[] {1});
      client.notification();
      assertThat(client.fetch(10, 0).getItemsCount()).isOne();
      new PeerJobs(a.context).runOnce();
      new NodeConnectionPointsSeenJob(a.context).work();
      // the announcement of its mailbox reaches the other node
      awaitAnnouncement(b, client.ohId());

      assertThat(a.context.getPeerList().snapshot()).containsExactlyInAnyOrderElementsOf(peers);
      assertThat(b.context.getPeerList().snapshot())
          .allMatch(peer -> peer.isAttachedNodeV24() || peer.getNodeId() == null);
      assertThat(a.context.getNodeStore().size()).isEqualTo(knownNodes);
      assertThat(a.context.getNodeStore().getNodeGraph().vertexSet()).hasSize(vertices);
      assertThat(peers).noneMatch(Peer::isLightClient).allMatch(peer -> peer.getNode() == null);
    }
  }
}
