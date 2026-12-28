package im.redpanda.routing;

import im.redpanda.crypto.Aead;
import im.redpanda.crypto.DiffieHellman;
import im.redpanda.crypto.Kdf;
import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.SuiteId;
import im.redpanda.crypto.suite.OnionSuite;
import im.redpanda.crypto.suite.SuiteRegistry;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.crypt.SecureRandoms;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.util.Objects;

/**
 * Onion packet of protocol 24: the fixed-size multi-hop garlic packet of {@link FlaschenpostV2}
 * with the suite named in its header. {@link GarlicRouter} takes it on protocol 24; {@link
 * OnionOriginV24} and {@link ReverseGarlicV24} build it.
 *
 * <p>Wire format — every packet is exactly {@link OnionSuite#cellSize()} bytes of the named suite:
 *
 * <pre>
 * [1  version = 0x03]
 * [2  suite_id]
 * [4  packet_id]          // random int, dedup + loop protection
 * [20 next_hop]           // KademliaId of the relay that can peel this layer
 * [nonce]                 // length of the suite's AEAD
 * [ephemeral_pub]         // public key length of the suite's key agreement
 * [4  ciphertext_len]
 * [N  ciphertext + tag]
 * [P  random padding]     // fill to cellSize
 * </pre>
 *
 * <p>Every layer is bound to the suite: {@code key = expand(extract(salt = ephemeralPub, ikm =
 * shared secret), info = "rp-onion-v24" | suite_id, AEAD key length)} with the suite's KDF, and the
 * AEAD's associated data is {@code version | suite_id | next_hop}. {@code packet_id} and the
 * padding are not authenticated: a relay draws both anew.
 *
 * <p>One suite holds for all layers of a packet, so the inner layers name none: a relay rebuilds
 * the packet with the suite of the packet it peeled. The layer plaintexts and their command bytes
 * are those of {@link FlaschenpostV2}; a {@link FlaschenpostV2#CMD_FORWARD} plaintext is {@code
 * [cmd][20 next_hop][nonce][ephemeral_pub][4 ciphertext_len][ciphertext + tag]}. What differs is
 * the return path block inside the ack layer: on protocol 24 it is a {@code ReturnPathV24}.
 *
 * <p><b>Policy.</b> {@link #parse} only asks whether this build ships the suite. Whether the policy
 * accepts it is for the caller to decide before it opens the layer: it hands {@link #getSuite()} to
 * {@code PolicyView.accepts(Suite)}, so that no suite id leaves {@code im.redpanda.crypto}.
 */
public final class OnionPacketV24 {

  /** Version byte of the suite-tagged packet format. */
  public static final byte VERSION = 0x03;

  private static final byte[] HKDF_LABEL = "rp-onion-v24".getBytes(StandardCharsets.US_ASCII);

  /** Version and suite id: what {@link #parse} reads before it knows any length. */
  private static final int TAG_LEN = 1 + SuiteId.ENCODED_LENGTH;

  /** The part of a packet in front of the layer body: version, suite_id, packet_id, next_hop. */
  private static final int PREFIX_LEN = TAG_LEN + 4 + KademliaId.ID_LENGTH_BYTES;

  /** What {@link #parse} makes of a packet: the packet, or why it cannot go on. */
  public sealed interface Parsed permits Readable, Rejected {}

  /** A packet of a shipped suite, well-formed, its layer still sealed. */
  public record Readable(OnionPacketV24 packet) implements Parsed {}

  /** Why {@link #parse} returned no packet. */
  public enum Rejected implements Parsed {
    /** Not a packet of this format: wrong version, wrong size or a length out of bounds. */
    MALFORMED,
    /** The header names a suite this build does not ship. */
    UNKNOWN_SUITE
  }

  private final OnionSuite suite;
  private final int packetId;
  private final KademliaId nextHop;
  private final byte[] nonce;
  private final byte[] ephemeralPub;
  private final byte[] ciphertext;

  private OnionPacketV24(
      OnionSuite suite,
      int packetId,
      KademliaId nextHop,
      byte[] nonce,
      byte[] ephemeralPub,
      byte[] ciphertext) {
    this.suite = suite;
    this.packetId = packetId;
    this.nextHop = nextHop;
    this.nonce = nonce;
    this.ephemeralPub = ephemeralPub;
    this.ciphertext = ciphertext;
  }

  /** Length of a layer body prefix: {@code [nonce][ephemeral_pub][4 ciphertext_len]}. */
  public static int bodyHeaderLength(OnionSuite suite) {
    return suite.aead().nonceLength() + suite.keyAgreement().publicKeyLength() + 4;
  }

  /** Header length before the ciphertext: prefix and body header. */
  public static int headerLength(OnionSuite suite) {
    return PREFIX_LEN + bodyHeaderLength(suite);
  }

  /** Maximum ciphertext length (including tag) that fits into a packet. */
  public static int maxCiphertextLength(OnionSuite suite) {
    return suite.cellSize() - headerLength(suite);
  }

  /** Minimum ciphertext length: the tag plus at least the 1-byte layer command. */
  public static int minCiphertextLength(OnionSuite suite) {
    return suite.aead().tagLength() + 1;
  }

  /**
   * Parses a packet under the suite its header names.
   *
   * @param suites the suites this build ships
   * @return the {@link Readable} packet, or the {@link Rejected} reason; never {@code null}
   */
  public static Parsed parse(SuiteRegistry suites, byte[] packet) {
    if (packet == null || packet.length < TAG_LEN) {
      return Rejected.MALFORMED;
    }
    ByteBuffer buffer = ByteBuffer.wrap(packet);
    if (buffer.get() != VERSION) {
      return Rejected.MALFORMED;
    }
    OnionSuite suite = suites.readOnion(buffer).orElse(null);
    if (suite == null) {
      return Rejected.UNKNOWN_SUITE;
    }
    if (packet.length != suite.cellSize()) {
      return Rejected.MALFORMED;
    }
    int packetId = buffer.getInt();
    KademliaId nextHop = KademliaId.fromBuffer(buffer);
    byte[] nonce = new byte[suite.aead().nonceLength()];
    buffer.get(nonce);
    byte[] ephemeralPub = new byte[suite.keyAgreement().publicKeyLength()];
    buffer.get(ephemeralPub);
    int ciphertextLen = buffer.getInt();
    if (ciphertextLen < minCiphertextLength(suite) || ciphertextLen > maxCiphertextLength(suite)) {
      return Rejected.MALFORMED;
    }
    byte[] ciphertext = new byte[ciphertextLen];
    buffer.get(ciphertext);
    // remaining bytes are padding and are ignored
    return new Readable(
        new OnionPacketV24(suite, packetId, nextHop, nonce, ephemeralPub, ciphertext));
  }

  /**
   * Assembles a packet of the suite's cell size from a layer body ({@code
   * [nonce][ephemeral_pub][ct_len][ct]} as produced by {@link #encryptLayer} or carried inside a
   * peeled {@code CMD_FORWARD} plaintext) and fills the rest with random padding. The suite must be
   * the one the body was encrypted under.
   *
   * @throws IllegalArgumentException if the body does not fit or is too short
   */
  public static byte[] buildPacket(
      OnionSuite suite, int packetId, KademliaId nextHop, byte[] body) {
    int minBodyLen = bodyHeaderLength(suite) + minCiphertextLength(suite);
    int maxBodyLen = suite.cellSize() - PREFIX_LEN;
    if (body.length < minBodyLen || body.length > maxBodyLen) {
      throw new IllegalArgumentException("invalid onion v24 body length: " + body.length);
    }
    ByteBuffer buffer = ByteBuffer.allocate(suite.cellSize());
    buffer.put(VERSION);
    suite.writeId(buffer);
    buffer.putInt(packetId);
    buffer.put(nextHop.getBytes());
    buffer.put(body);
    byte[] padding = new byte[buffer.remaining()];
    SecureRandoms.nextBytes(padding);
    buffer.put(padding);
    return buffer.array();
  }

  /**
   * Encrypts one layer for the given hop: a random nonce, a fresh ephemeral key pair of the suite's
   * key agreement, and the suite bound into key and associated data.
   *
   * @param hopEncryptionKey the hop's static encryption key, a handle of the suite's key agreement
   * @return the layer body {@code [nonce][ephemeral_pub][4 ct_len][ciphertext + tag]}
   * @throws java.security.InvalidKeyException if the hop's key is degenerate or of another
   *     algorithm
   */
  public static byte[] encryptLayer(
      OnionSuite suite, PublicKey hopEncryptionKey, KademliaId hopId, byte[] plaintext)
      throws GeneralSecurityException {
    Objects.requireNonNull(hopEncryptionKey, "hopEncryptionKey");
    DiffieHellman keyAgreement = suite.keyAgreement();
    Aead aead = suite.aead();

    byte[] nonce = SecureRandoms.randomBytes(aead.nonceLength());
    KeyPair ephemeralKey = keyAgreement.generateKeyPair();
    byte[] ephemeralPub = ephemeralKey.publicKey().bytes();

    byte[] key =
        deriveKey(
            suite, keyAgreement.agree(ephemeralKey.privateKey(), hopEncryptionKey), ephemeralPub);
    byte[] ciphertext = aead.seal(key, nonce, plaintext, associatedData(suite, hopId));

    ByteBuffer body = ByteBuffer.allocate(bodyHeaderLength(suite) + ciphertext.length);
    body.put(nonce);
    body.put(ephemeralPub);
    body.putInt(ciphertext.length);
    body.put(ciphertext);
    return body.array();
  }

  /**
   * Decrypts this packet's layer with one static encryption key of ours. A relay that holds several
   * (the current one and retained ones) may try the next one after an {@link
   * im.redpanda.crypto.AeadAuthenticationException}; an {@link java.security.InvalidKeyException}
   * for a degenerate ephemeral key is the same for every key.
   *
   * @throws im.redpanda.crypto.AeadAuthenticationException if the layer is not encrypted to this
   *     key or was tampered with — the caller drops the packet silently
   * @throws java.security.InvalidKeyException if the layer's ephemeral key is malformed or
   *     degenerate, or our key is not of the suite's algorithm
   */
  public byte[] decryptLayer(PrivateKey encryptionKey) throws GeneralSecurityException {
    Objects.requireNonNull(encryptionKey, "encryptionKey");
    DiffieHellman keyAgreement = suite.keyAgreement();
    byte[] key =
        deriveKey(
            suite,
            keyAgreement.agree(encryptionKey, keyAgreement.publicKey(ephemeralPub)),
            ephemeralPub);
    return suite.aead().open(key, nonce, ciphertext, associatedData(suite, nextHop));
  }

  /** {@code version | suite_id | next_hop}. */
  private static byte[] associatedData(OnionSuite suite, KademliaId nextHop) {
    ByteBuffer data = ByteBuffer.allocate(TAG_LEN + KademliaId.ID_LENGTH_BYTES);
    data.put(VERSION);
    suite.writeId(data);
    data.put(nextHop.getBytes());
    return data.array();
  }

  private static byte[] deriveKey(
      OnionSuite suite, byte[] sharedSecret, byte[] ephemeralPublicKey) {
    ByteBuffer info = ByteBuffer.allocate(HKDF_LABEL.length + SuiteId.ENCODED_LENGTH);
    info.put(HKDF_LABEL);
    suite.writeId(info);
    Kdf kdf = suite.kdf();
    return kdf.expand(
        kdf.extract(ephemeralPublicKey, sharedSecret), info.array(), suite.aead().keyLength());
  }

  /**
   * The layer dedup key: {@code [suite_id][ephemeral_pub][nonce]}, what the layer's sender fixed
   * for the key derivation and the AEAD.
   */
  byte[] layerReplayKey() {
    ByteBuffer key =
        ByteBuffer.allocate(SuiteId.ENCODED_LENGTH + ephemeralPub.length + nonce.length);
    suite.writeId(key);
    key.put(ephemeralPub);
    key.put(nonce);
    return key.array();
  }

  /** The suite the header names: the one to check, open with and forward under. */
  public OnionSuite getSuite() {
    return suite;
  }

  public int getPacketId() {
    return packetId;
  }

  public KademliaId getNextHop() {
    return nextHop;
  }
}
