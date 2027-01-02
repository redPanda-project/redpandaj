package im.redpanda.transport;

import im.redpanda.crypto.policy.TestPolicies;
import im.redpanda.crypto.suite.OnionSuite;
import im.redpanda.dht.DhtRecordV24;
import im.redpanda.dht.StoredRecord;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.crypt.SecureRandoms;
import im.redpanda.identity.crypt.Sha256Hash;
import im.redpanda.mailbox.OhDht;
import im.redpanda.mailbox.OhId;
import im.redpanda.mailbox.ReturnPath;
import im.redpanda.mailbox.ReturnPathV24;
import im.redpanda.proto.KademliaStore;
import im.redpanda.routing.FlaschenpostV2;
import im.redpanda.routing.OnionPacketV24;
import im.redpanda.transport.LinkTestNodes.Node;
import im.redpanda.transport.v24.CommandV24;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.security.GeneralSecurityException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;

/**
 * What the app sends, built as the app does it today. The only class of the test that knows the
 * formats.
 *
 * <p>A way is the list of the nodes that open a layer. The way of a message ends at the node with
 * the mailbox of the recipient, a way back at the node with the own mailbox.
 */
final class ViewSenderV24 {

  /**
   * A person: the connection which owns the mailbox, the one that sends, and where the announcement
   * of the mailbox is on the day the person is made.
   */
  record Person(LightClientV24 mailbox, LightClientV24 entry, StoredRecord.Key announcement) {

    Person(LightClientV24 mailbox, LightClientV24 entry) {
      this(
          mailbox,
          entry,
          OhDht.announceKey(TestPolicies.SUITES, mailbox.ohId(), System.currentTimeMillis()));
    }
  }

  private static final OnionSuite SUITE =
      TestPolicies.SUITES.onion(TestPolicies.O_C1).orElseThrow();

  /** The return paths built so far. */
  private int paths;

  /**
   * The bytes that stand for the mailbox of a person. Every new number for a mailbox has to be
   * added here, the checks search for nothing else.
   */
  static List<byte[]> mailboxIds(Person person) {
    OhId ohId = person.mailbox().ohId();
    List<byte[]> ids = new ArrayList<>(person.mailbox().registrationKeys());
    ids.add(ohId.toBytes());
    ids.add(Sha256Hash.create(ohId.toBytes()).getBytes());
    ids.add(person.announcement().location().getBytes());
    ids.add(person.announcement().signer());
    return ids;
  }

  /** What every holder of a published record has of it. */
  static List<byte[]> published(DhtRecordV24 record) {
    return List.of(record.toProto().toByteArray(), record.getId().getBytes(), record.signerId());
  }

  void message(Person from, Person to, List<Node> way, List<Node> back)
      throws IOException, GeneralSecurityException {
    byte[] path = returnPath(from, back);
    byte[] content = SecureRandoms.randomBytes(200);
    ByteBuffer layer = ByteBuffer.allocate(1 + 20 + 1 + path.length + 4 + content.length);
    layer.put(FlaschenpostV2.CMD_DELIVER_ACKED).put(to.mailbox().ohId().toBytes());
    // no session tag of its own: nothing here answers a reply block
    layer.put((byte) 0).put(path).putInt(content.length).put(content);
    send(from, way, layer.array());
  }

  void publish(Person by, List<Node> way, DhtRecordV24 record)
      throws IOException, GeneralSecurityException {
    byte[] store = KademliaStore.newBuilder().setRecord(record.toProto()).build().toByteArray();
    ByteBuffer layer = ByteBuffer.allocate(1 + 4 + store.length);
    send(
        by,
        way,
        layer.put(FlaschenpostV2.CMD_RECORD_STORE).putInt(store.length).put(store).array());
  }

  void search(Person by, List<Node> way, DhtRecordV24 record, List<Node> back)
      throws IOException, GeneralSecurityException {
    byte[] path = returnPath(by, back);
    ByteBuffer layer = ByteBuffer.allocate(1 + 20 + 32 + path.length);
    layer.put(FlaschenpostV2.CMD_RECORD_LOOKUP).put(record.getId().getBytes());
    send(by, way, layer.put(record.signerId()).put(path).array());
  }

  /** A return path over {@code back} into the mailbox of {@code owner}. */
  private byte[] returnPath(Person owner, List<Node> back) {
    // each path has its own expiry, so that the result does not depend on the clock
    long expiresAt = System.currentTimeMillis() / 1000 + 3600 + paths++;
    return new ReturnPathV24(
            SUITE,
            expiresAt,
            owner.mailbox().ohId(),
            SecureRandoms.randomBytes(FlaschenpostV2.SESSION_TAG_LEN),
            back.stream().map(node -> new ReturnPath.Hop(id(node), key(node))).toList())
        .serialize();
  }

  private static void send(Person from, List<Node> way, byte[] innermost)
      throws IOException, GeneralSecurityException {
    byte[] plaintext = innermost;
    byte[] body = null;
    for (int i = way.size() - 1; i >= 0; i--) {
      if (body != null) {
        ByteBuffer forward = ByteBuffer.allocate(1 + 20 + body.length);
        forward.put(FlaschenpostV2.CMD_FORWARD).put(id(way.get(i + 1)).getBytes()).put(body);
        plaintext = forward.array();
      }
      body =
          OnionPacketV24.encryptLayer(
              SUITE, SUITE.keyAgreement().publicKey(key(way.get(i))), id(way.get(i)), plaintext);
    }
    from.entry()
        .send(
            CommandV24.FLASCHENPOST_V2,
            OnionPacketV24.buildPacket(
                SUITE, ThreadLocalRandom.current().nextInt(), id(way.get(0)), body));
  }

  private static KademliaId id(Node node) {
    return KademliaId.fromFingerprint(node.speaker.fingerprint());
  }

  /** The onion key of a node, as everybody gets it from its key bundle. */
  static byte[] key(Node node) {
    return node.speaker.bundle().content().hopKey(SUITE).orElseThrow().bytes();
  }
}
