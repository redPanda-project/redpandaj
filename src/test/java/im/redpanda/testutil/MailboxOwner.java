package im.redpanda.testutil;

import im.redpanda.dht.KadContent;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.NodeId;
import im.redpanda.mailbox.OhDht;
import im.redpanda.mailbox.OhId;
import im.redpanda.mailbox.OutboundHandleStore.HandleRecord;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * A mailbox owner for tests: an auth key and the mailbox id derived from it. The signed byte
 * layouts are assembled here independently of production code.
 */
public final class MailboxOwner {

  private static final Map<OhId, MailboxOwner> BY_ID = new ConcurrentHashMap<>();

  private final NodeId key;
  private final OhId ohId;

  private MailboxOwner(NodeId key) {
    this.key = key;
    this.ohId = OhId.derivedFrom(key.getVerifyKeyBytes());
    BY_ID.put(ohId, this);
  }

  public static MailboxOwner create() {
    return new MailboxOwner(NodeId.generateWithSimpleKey());
  }

  public static MailboxOwner of(NodeId key) {
    return new MailboxOwner(key);
  }

  /** The owner of an id handed out by this class before. */
  public static MailboxOwner of(OhId ohId) {
    MailboxOwner owner = BY_ID.get(ohId);
    if (owner == null) {
      throw new IllegalArgumentException("no test owner for " + ohId);
    }
    return owner;
  }

  public OhId ohId() {
    return ohId;
  }

  public byte[] publicKey() {
    return key.getVerifyKeyBytes();
  }

  public byte[] sign(byte[] message) {
    return key.sign(message);
  }

  /** A handle of this mailbox with the owner signature for {@code nodeId}. */
  public HandleRecord record(KademliaId nodeId, long now, long expiresAtMs) {
    return new HandleRecord(
        publicKey(),
        now,
        expiresAtMs,
        ownerSignature(nodeId, expiresAtMs),
        expiresAtMs,
        nodeId.getBytes());
  }

  /** The announce record of this mailbox as {@code host} publishes it. */
  public KadContent announcement(KademliaId host, long now) {
    return OhDht.buildAnnounceContent(ohId, host, record(host, now, now + 7 * 86_400_000L), now);
  }

  /** {@code 0x02 || "redpanda.oh.owner.v1" || oh_id || node_id || expires_at_ms}. */
  public byte[] ownerSignature(KademliaId nodeId, long expiresAtMs) {
    byte[] tag = "redpanda.oh.owner.v1".getBytes(StandardCharsets.US_ASCII);
    ByteBuffer buffer = ByteBuffer.allocate(1 + tag.length + 20 + 20 + 8);
    buffer.put((byte) 0x02).put(tag);
    ohId.writeTo(buffer);
    buffer.put(nodeId.getBytes()).putLong(expiresAtMs);
    return sign(buffer.array());
  }
}
