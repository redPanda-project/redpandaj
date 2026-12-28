package im.redpanda.mailbox;

import im.redpanda.crypto.suite.OnionSuite;
import im.redpanda.crypto.suite.SuiteRegistry;
import im.redpanda.identity.KademliaId;
import im.redpanda.routing.FlaschenpostV2;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Objects;

/**
 * Return-path block of protocol 24: the {@link ReturnPath} with the onion suite of its hop keys and
 * an expiry.
 *
 * <pre>
 * [1  version = 0x02]
 * [2  suite_id]           // one suite for all hops
 * [8  expires_at]         // Unix seconds
 * [20 ack_oh_id]
 * [16 ack_session_tag]
 * [1  hop_count]          // 0..ReturnPath.MAX_HOPS
 * hop_count x [20 kademlia_id][key-agreement public key, length of the suite]
 * </pre>
 *
 * <p>On protocol 24 this is also what {@code FlaschenpostPut.return_path} carries; the comment on
 * that field in the proto file describes the protocol-23 block. A node passes the bytes on
 * unchanged and, once the path is no longer usable, stores the message without an R-ACK.
 *
 * <p>Parsing only asks whether the block is well-formed and of a suite this build ships. Before the
 * block is used, {@link #isValidAt} and the policy have to accept it.
 */
public record ReturnPathV24(
    OnionSuite suite, long expiresAt, OhId ackOhId, byte[] ackSessionTag, List<ReturnPath.Hop> hops)
    implements AckPath {

  /** Version byte of the block. */
  public static final byte VERSION = 0x02;

  /** Bound on an input before it is copied: a block has to fit into one onion cell. */
  static final int MAX_SERIALIZED_LEN = 2048;

  /** How far the clock of the sender may be ahead of ours, in seconds. */
  private static final long CLOCK_SKEW_SECONDS = 600;

  /** Everything behind the suite id and in front of the hops. */
  private static final int FIELDS_LEN =
      Long.BYTES + KademliaId.ID_LENGTH_BYTES + FlaschenpostV2.SESSION_TAG_LEN + 1;

  /** Validates the wire-format invariants up front so {@link #serialize()} cannot fail late. */
  public ReturnPathV24 {
    Objects.requireNonNull(suite, "suite");
    Objects.requireNonNull(ackOhId, "ackOhId");
    if (ackSessionTag.length != FlaschenpostV2.SESSION_TAG_LEN) {
      throw new IllegalArgumentException("invalid ack_session_tag length: " + ackSessionTag.length);
    }
    if (hops.size() > ReturnPath.MAX_HOPS) {
      throw new IllegalArgumentException("too many return-path hops: " + hops.size());
    }
    for (ReturnPath.Hop hop : hops) {
      if (hop.encryptionPub().length != suite.keyAgreement().publicKeyLength()) {
        throw new IllegalArgumentException(
            "invalid hop encryption key length: " + hop.encryptionPub().length);
      }
    }
  }

  /**
   * Parses a block from the buffer's current position, consuming exactly the block.
   *
   * @param suites the suites this build ships
   * @return the block, or {@code null} if it is malformed, of another version or of a suite this
   *     build does not ship
   */
  public static ReturnPathV24 parse(SuiteRegistry suites, ByteBuffer buffer) {
    // version and suite id (2 bytes) come before any length is known
    if (buffer.remaining() < 3 || buffer.get() != VERSION) {
      return null;
    }
    OnionSuite suite = suites.readOnion(buffer).orElse(null);
    if (suite == null || buffer.remaining() < FIELDS_LEN) {
      return null;
    }
    long expiresAt = buffer.getLong();
    OhId ackOhId = OhId.readGarlicSlot(buffer);
    byte[] ackSessionTag = new byte[FlaschenpostV2.SESSION_TAG_LEN];
    buffer.get(ackSessionTag);
    int hopCount = buffer.get() & 0xFF;
    int keyLength = suite.keyAgreement().publicKeyLength();
    if (hopCount > ReturnPath.MAX_HOPS
        || buffer.remaining() < hopCount * (KademliaId.ID_LENGTH_BYTES + keyLength)) {
      return null;
    }
    ReturnPath.Hop[] hops = new ReturnPath.Hop[hopCount];
    for (int i = 0; i < hopCount; i++) {
      KademliaId kademliaId = KademliaId.fromBuffer(buffer);
      byte[] encryptionPub = new byte[keyLength];
      buffer.get(encryptionPub);
      hops[i] = new ReturnPath.Hop(kademliaId, encryptionPub);
    }
    return new ReturnPathV24(suite, expiresAt, ackOhId, ackSessionTag, List.of(hops));
  }

  /** Like {@link #parse}, but the array has to hold exactly one block. */
  public static ReturnPathV24 parseExact(SuiteRegistry suites, byte[] serialized) {
    ByteBuffer buffer = ByteBuffer.wrap(serialized);
    ReturnPathV24 returnPath = parse(suites, buffer);
    return returnPath != null && !buffer.hasRemaining() ? returnPath : null;
  }

  /** Serializes this block into the documented wire format. */
  public byte[] serialize() {
    int hopLength = KademliaId.ID_LENGTH_BYTES + suite.keyAgreement().publicKeyLength();
    ByteBuffer buffer = ByteBuffer.allocate(3 + FIELDS_LEN + hops.size() * hopLength);
    buffer.put(VERSION);
    suite.writeId(buffer);
    buffer.putLong(expiresAt);
    ackOhId.writeTo(buffer);
    buffer.put(ackSessionTag);
    buffer.put((byte) hops.size());
    for (ReturnPath.Hop hop : hops) {
      buffer.put(hop.kademliaId().getBytes());
      buffer.put(hop.encryptionPub());
    }
    return buffer.array();
  }

  /**
   * Whether the block has not expired at {@code nowSeconds} and does not reach further ahead than a
   * return path may live, plus {@value #CLOCK_SKEW_SECONDS} seconds for the sender's clock.
   *
   * @param nowSeconds the current time in Unix seconds, not negative
   */
  public boolean isValidAt(SuiteRegistry suites, long nowSeconds) {
    // the first test also leaves no room for an overflow of the difference
    return expiresAt > nowSeconds
        && expiresAt - nowSeconds - CLOCK_SKEW_SECONDS <= suites.maxReturnPathLifetimeSeconds();
  }
}
