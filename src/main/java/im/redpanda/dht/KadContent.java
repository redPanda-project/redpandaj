package im.redpanda.dht;

import com.google.protobuf.ByteString;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.NodeId;
import im.redpanda.identity.crypt.Sha256Hash;
import im.redpanda.proto.KademliaGetAnswer;
import im.redpanda.proto.KademliaStore;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.text.SimpleDateFormat;
import java.util.Date;
import java.util.TimeZone;

public class KadContent implements StoredRecord {

  public static final String pattern = "dd.MM.yy";

  private KademliaId
      id; // we store the ID duplicated because of performance reasons (new lookup in the hashmap
  // costs more than a bit of memory)
  private long timestamp; // created at (or updated)
  private final byte[] pubkey;
  private byte[] content;
  private byte[] signature;

  /**
   * Creates a new KadContent object, please note that the KademliaId will be computed from the
   * timestamp and public key to ensure the integrity of the KademliaId and timestamp.
   *
   * @param timestamp
   * @param pubkey
   * @param content
   */
  public KadContent(long timestamp, byte[] pubkey, byte[] content) {
    this.timestamp = timestamp;
    this.pubkey = pubkey;
    this.content = content;
  }

  /**
   * Creates a new KadContent object, please note that the KademliaId will be computed from the
   * timestmap and public key to ensure the integrity of the KademliaId and timestamp.
   *
   * @param timestamp
   * @param pubkey
   * @param content
   * @param signature
   */
  public KadContent(long timestamp, byte[] pubkey, byte[] content, byte[] signature) {
    this.timestamp = timestamp;
    this.pubkey = pubkey;
    this.content = content;
    this.signature = signature;
  }

  /**
   * Creates a new KadContent object, please note that the KademliaId will be computed from the
   * timestmap and public key to ensure the integrity of the KademliaId and timestamp.
   *
   * @param pubkey
   * @param content
   */
  public KadContent(byte[] pubkey, byte[] content) {
    this.timestamp = System.currentTimeMillis();
    this.pubkey = pubkey;
    this.content = content;
  }

  @Override
  public void writeTo(KademliaStore.Builder store) {
    store
        .setTimestamp(timestamp)
        .setPublicKey(ByteString.copyFrom(pubkey))
        .setContent(ByteString.copyFrom(content))
        .setSignature(ByteString.copyFrom(getSignature()));
  }

  @Override
  public void writeTo(KademliaGetAnswer.Builder answer) {
    answer
        .setTimestamp(timestamp)
        .setPublicKey(ByteString.copyFrom(pubkey))
        .setContent(ByteString.copyFrom(content))
        .setSignature(ByteString.copyFrom(getSignature()));
  }

  public byte[] getPubkey() {
    return pubkey;
  }

  @Override
  public KademliaId getId() {
    if (id == null) {
      id = createKademliaId(timestamp, pubkey);
    }

    return id;
  }

  public static KademliaId createKademliaId(NodeId nodeId) {
    return createKademliaId(System.currentTimeMillis(), nodeId.exportPublic());
  }

  public static KademliaId createKademliaId(long timestamp, byte[] publicKey) {
    SimpleDateFormat simpleDateFormat = new SimpleDateFormat(pattern);
    simpleDateFormat.setTimeZone(TimeZone.getTimeZone("UTC"));
    // todo lets check if this is the correct time zone for the dart code as well...
    String date = simpleDateFormat.format(new Date(timestamp));

    //            System.out.println("kadcontent date: " + date);

    byte[] dateBytes = date.getBytes(StandardCharsets.UTF_8);

    ByteBuffer byteBuffer = ByteBuffer.allocate(dateBytes.length + publicKey.length);
    byteBuffer.put(dateBytes);
    byteBuffer.put(publicKey);

    byte[] sha256 = Sha256Hash.create(byteBuffer.array()).getBytes();
    return KademliaId.fromFirstBytes(sha256);
  }

  public void setId(KademliaId id) {
    this.id = id;
  }

  @Override
  public long getTimestamp() {
    return timestamp;
  }

  /** For tests: an old record. */
  void setTimestamp(long timestamp) {
    this.timestamp = timestamp;
  }

  @Override
  public byte[] getContent() {
    return content;
  }

  public void setContent(byte[] content) {
    this.content = content;
  }

  /** Bytes of content, public key and signature. */
  int storedLength() {
    return content.length
        + (pubkey == null ? 0 : pubkey.length)
        + (signature == null ? 0 : signature.length);
  }

  public byte[] getSignature() {
    if (signature == null) {
      throw new RuntimeException("this content was not signed, signature is null!");
    }
    return signature;
  }

  public Sha256Hash createHash() {

    ByteBuffer buffer = ByteBuffer.allocate(8 + content.length);
    buffer.putLong(timestamp);
    buffer.put(content);

    Sha256Hash hash = Sha256Hash.create(buffer.array());
    return hash;
  }

  public void signWith(NodeId nodeId) {
    Sha256Hash hash = createHash();

    signature = nodeId.sign(hash.getBytes());
  }

  /** Verifies the Ed25519 signature (64 bytes) against the embedded 64-byte public key export. */
  public boolean verify() {
    Sha256Hash hash = createHash();

    NodeId pubNodId;
    try {
      pubNodId = NodeId.importPublic(pubkey);
    } catch (IllegalArgumentException e) {
      // malformed or legacy (pre-MS03, 65-byte brainpool) public key
      return false;
    }

    return pubNodId.verify(hash.getBytes(), getSignature());
  }
}
