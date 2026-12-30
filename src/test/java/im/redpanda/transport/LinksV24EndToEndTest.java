package im.redpanda.transport;

import static im.redpanda.transport.LinkTestNodes.await;
import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.ByteString;
import im.redpanda.core.Command;
import im.redpanda.core.TestNodePolicies;
import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.identity.TestSpeakers;
import im.redpanda.crypto.policy.MemoryPolicyStore;
import im.redpanda.crypto.policy.TestPolicies;
import im.redpanda.crypto.policy.TestRoots;
import im.redpanda.crypto.suite.OnionSuite;
import im.redpanda.dht.DhtRecordV24;
import im.redpanda.dht.RecordLookupJob;
import im.redpanda.dht.TestRecords;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.NodeId;
import im.redpanda.identity.crypt.SecureRandoms;
import im.redpanda.mailbox.OhAnnounceJob;
import im.redpanda.mailbox.OhDht;
import im.redpanda.mailbox.OutboundService;
import im.redpanda.mailbox.OutboundStore;
import im.redpanda.mailbox.ReturnPathV24;
import im.redpanda.outbound.v1.FetchResponse;
import im.redpanda.outbound.v1.Status;
import im.redpanda.proto.FlaschenpostPut;
import im.redpanda.proto.KademliaStore;
import im.redpanda.routing.FlaschenpostV2;
import im.redpanda.routing.OnionPacketV24;
import im.redpanda.transport.LinkTestNodes.Node;
import im.redpanda.transport.LinkTestNodes.Settings24;
import im.redpanda.transport.v24.CommandV24;
import java.nio.ByteBuffer;
import java.security.GeneralSecurityException;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** One way through everything protocol 24 changes in mailboxes and DHT, between local nodes. */
class LinksV24EndToEndTest {

  private final LinkTestNodes nodes = new LinkTestNodes();

  @AfterEach
  void tearDown() {
    nodes.close();
  }

  private Node node(TestSpeakers.Node identity, OutboundStore store) {
    Settings24 settings = new Settings24();
    settings.own = identity;
    Node node = nodes.node(settings);
    OutboundService mailboxes = new OutboundService(store, node.context);
    mailboxes.setOhRegisteredListener(
        ohId -> OhAnnounceJob.announceNewRegistration(node.context, ohId));
    node.context.setOutboundService(mailboxes);
    node.context.setSuiteRegistry(TestPolicies.SUITES);
    node.context.setNodePolicy(
        TestNodePolicies.of(
            new TestPolicies(TestRoots.TESTNET).service(1, new MemoryPolicyStore())));
    return node;
  }

  private static void connect(Node from, Node to) {
    from.awaitDialed(from.dial(to));
    for (Node[] pair : new Node[][] {{from, to}, {to, from}}) {
      await(() -> pair[0].links.servicePeers().node(pair[1].speaker.fingerprint()).isPresent());
      pair[0]
              .links
              .servicePeers()
              .node(pair[1].speaker.fingerprint())
              .orElseThrow()
              .connectedSince -=
          60_000;
    }
  }

  private static KademliaId id(TestSpeakers.Node node) {
    return KademliaId.fromFingerprint(node.speaker().fingerprint());
  }

  private LightClientV24 client(Node node) throws Exception {
    return new LightClientV24(nodes, node, NodeId.generateWithSimpleKey());
  }

  /** An onion with one layer, for the node at {@code hop} to open. */
  private static byte[] onion(Node hop, byte[] command) throws GeneralSecurityException {
    OnionSuite suite = TestPolicies.SUITES.onion(TestPolicies.O_C1).orElseThrow();
    PublicKey key = hop.speaker.bundle().content().hopKey(suite).orElseThrow();
    KademliaId id = KademliaId.fromFingerprint(hop.speaker.fingerprint());
    return OnionPacketV24.buildPacket(
        suite,
        ThreadLocalRandom.current().nextInt(),
        id,
        OnionPacketV24.encryptLayer(suite, key, id, command));
  }

  @Test
  void mailboxAndChannelRecordWorkFromEndToEnd() throws Exception {
    // a - b - c, b closer to c than a is, so that greedy routing gets from a to c
    TestSpeakers.Node first = nodes.speakers.node();
    TestSpeakers.Node middle = nodes.speakers.node();
    TestSpeakers.Node last = nodes.speakers.node();
    while (id(middle)
            .getInt()
            .xor(id(last).getInt())
            .compareTo(id(first).getInt().xor(id(last).getInt()))
        >= 0) {
      first = nodes.speakers.node();
      middle = nodes.speakers.node();
    }
    OutboundStore storeOfA = OutboundStore.inMemory();
    Node a = node(first, storeOfA);
    Node b = node(middle, OutboundStore.inMemory());
    Node c = node(last, OutboundStore.inMemory());
    connect(a, b);
    connect(c, b);

    try (LightClientV24 owner = client(a);
        LightClientV24 sender = client(c)) {
      assertThat(owner.register()).isEqualTo(Status.OK);
      assertThat(owner.subscribe()).isEqualTo(Status.OK);

      // the deposit: c has no link to a and knows the host of the mailbox from the announcement
      var announcement =
          OhDht.announceKey(TestPolicies.SUITES, owner.ohId(), System.currentTimeMillis());
      await(
          () ->
              b.context.getKadStoreManager().get(announcement.location(), announcement.signer())
                  != null);
      byte[] content = SecureRandoms.randomBytes(500);
      sender.send(
          CommandV24.FLASCHENPOST_PUT,
          FlaschenpostPut.newBuilder()
              .setOhId(owner.ohId().toByteString())
              .setContent(ByteString.copyFrom(content))
              .build()
              .toByteArray());
      assertThat(owner.notification().getOhId()).isEqualTo(owner.ohId().toByteString());
      FetchResponse fetched = owner.fetch(10, 0);
      assertThat(fetched.getItemsList())
          .singleElement()
          .satisfies(item -> assertThat(item.getPayload().toByteArray()).isEqualTo(content));
      assertThat(owner.ack(fetched.getNextCursor())).isEqualTo(Status.OK);
      assertThat(owner.fetch(10, 0).getItemsCount()).isZero();

      // the same store with the switch off
      assertThat(statusWithoutTheSwitch(storeOfA, owner)).isEqualTo(Status.NOT_FOUND);

      // node c stores a channel record it gets through an onion
      byte[] secret = TestRecords.secret();
      DhtRecordV24 record =
          DhtRecordV24.create(
              TestPolicies.SUITES,
              DhtRecordV24.KIND_CHANNEL,
              secret,
              new byte[1024],
              System.currentTimeMillis());
      byte[] store = KademliaStore.newBuilder().setRecord(record.toProto()).build().toByteArray();
      sender.send(
          CommandV24.FLASCHENPOST_V2,
          onion(
              c,
              ByteBuffer.allocate(1 + 4 + store.length)
                  .put(FlaschenpostV2.CMD_RECORD_STORE)
                  .putInt(store.length)
                  .put(store)
                  .array()));
      await(() -> c.context.getKadStoreManager().get(record.getId(), record.signerId()) != null);

      // another node, which links up only now, finds it for its client
      Node d = node(nodes.speakers.node(), OutboundStore.inMemory());
      connect(d, c);
      assertThat(d.context.getKadStoreManager().get(record.getId(), record.signerId())).isNull();
      try (LightClientV24 reader = client(d)) {
        assertThat(reader.register()).isEqualTo(Status.OK);
        assertThat(reader.subscribe()).isEqualTo(Status.OK);
        ReturnPathV24 back =
            new ReturnPathV24(
                TestPolicies.SUITES.onion(TestPolicies.O_C1).orElseThrow(),
                System.currentTimeMillis() / 1000 + 3600,
                reader.ohId(),
                new byte[16],
                List.of());
        byte[] path = back.serialize();
        reader.send(
            CommandV24.FLASCHENPOST_V2,
            onion(
                d,
                ByteBuffer.allocate(1 + 20 + 32 + path.length)
                    .put(FlaschenpostV2.CMD_RECORD_LOOKUP)
                    .put(record.getId().getBytes())
                    .put(record.signerId())
                    .put(path)
                    .array()));
        reader.notification();
        assertThat(reader.fetch(10, 0).getItemsList())
            .singleElement()
            .satisfies(
                item ->
                    assertThat(item.getPayload().toByteArray())
                        .isEqualTo(RecordLookupJob.answer(record)));
      }

      assertThat(owner.revoke()).isEqualTo(Status.OK);
      assertThat(owner.fetch(10, 0).getStatus()).isEqualTo(Status.NOT_FOUND);
    }
  }

  /** What a protocol-23 service over the same store says to a fetch of the mailbox. */
  private static Status statusWithoutTheSwitch(OutboundStore store, LightClientV24 owner)
      throws Exception {
    Peer peer = new Peer("127.0.0.1", 12345);
    PeerTestSupport.initWriteBuffer(peer, 64 * 1024);
    PeerTestSupport.writeBuffer(peer).clear();
    peer.setConnected(true);
    new OutboundService(store, new KademliaId()).handleFetch(peer, owner.fetchRequest(10, 0));
    ByteBuffer answer = PeerTestSupport.writeBuffer(peer).flip();
    assertThat(answer.get()).isEqualTo(Command.OUTBOUND_FETCH_RES);
    byte[] body = new byte[answer.getInt()];
    answer.get(body);
    return FetchResponse.parseFrom(body).getStatus();
  }
}
