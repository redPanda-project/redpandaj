package im.redpanda.routing;

import im.redpanda.crypto.Aead;
import im.redpanda.crypto.DiffieHellman;
import im.redpanda.crypto.Kdf;
import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.suite.OnionSuite;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.crypt.SecureRandoms;
import im.redpanda.mailbox.ReturnPath;
import im.redpanda.mailbox.RoutingAckSender;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.util.Objects;

/**
 * Flaschenpost v2 (MS04): fixed-size multi-hop garlic packet.
 *
 * <p>The layer crypto and every length that follows from it come from the {@link OnionSuite} the
 * codec is given (MS-CA §8): the cell size, the nonce, the ephemeral public key and the tag. The
 * numbers below are those of the one onion suite of protocol 23 (X25519, AES-256-GCM, HKDF-SHA256,
 * 2048-byte cells).
 *
 * <p>Wire format — every packet is exactly {@link OnionSuite#cellSize()} (2048) bytes:
 *
 * <pre>
 * [1  version = 0x02]
 * [4  packet_id]          // random int, dedup + loop protection
 * [20 next_hop]           // KademliaId of the relay that can peel this layer
 * [12 nonce]              // AES-256-GCM nonce
 * [32 ephemeral_pub]      // X25519 ephemeral public key for this layer
 * [4  ciphertext_len]
 * [N  ciphertext + 16-byte GCM tag]
 * [P  random padding]     // fill to 2048 bytes total
 * </pre>
 *
 * <p>Key derivation: {@code key = HKDF-SHA256(ikm = X25519(ephemeralPriv, hopEncPub), salt =
 * ephemeralPub, info = "flaschenpost-v2")}. The AAD is the 20-byte {@code next_hop} KademliaId,
 * binding each layer to the relay that is meant to peel it. A relay that cannot authenticate the
 * layer drops the packet silently.
 *
 * <p>Layer plaintexts start with a command byte:
 *
 * <pre>
 * CMD_FORWARD        (0x01): [1 cmd][20 inner next_hop][12 nonce][32 ephemeral_pub][4 ct_len][ct + tag]
 * CMD_DELIVER        (0x02): [1 cmd][20 oh_id][4 payload_len][payload][optional padding]
 * CMD_DELIVER_TAGGED (0x03): [1 cmd][20 oh_id][16 session_tag][4 payload_len][payload][optional padding]
 * CMD_DELIVER_ACKED  (0x04): [1 cmd][20 oh_id][1 tag_len (0|16)][tag_len session_tag]
 *                            [return_path][4 payload_len][payload][optional padding]
 * </pre>
 *
 * <p>{@code CMD_DELIVER_TAGGED} (MS05) is the reverse-garlic deliver: identical to {@code
 * CMD_DELIVER} plus a 16-byte session tag that is stored on the mailbox {@code MailItem}, so the
 * fetching client can correlate the reply with a conversation. The tag stays inside the innermost
 * encrypted layer — relays never see it.
 *
 * <p>{@code CMD_DELIVER_ACKED} (MS06) is a deliver that requests an R-ACK: it carries an optional
 * session tag (length-prefixed, so tagged replies and untagged forward messages share one command)
 * followed by a {@link ReturnPath} block. The node that makes the final deposit decision builds a
 * {@code RoutingAck} and sends it back through the return-path hops as a standard MS04 onion (see
 * {@link RoutingAckSender}).
 *
 * <p>After peeling a {@code CMD_FORWARD} layer, the relay rebuilds a fresh 2048-byte packet with a
 * new random {@code packet_id}, the inner {@code next_hop} and the remaining plaintext as body,
 * padded with random bytes (see {@link #buildPacket}).
 */
public final class FlaschenpostV2 {

  /** Version byte of the fixed-size garlic packet format. */
  public static final byte VERSION = 0x02;

  /**
   * The cell size of protocol 23's onion suite, for callers outside this codec. The codec itself
   * never reads it: it takes the size from {@link OnionSuite#cellSize()} of the suite it is given.
   * {@code StandardSuitesTest} ties the two together.
   */
  public static final int PACKET_SIZE = 2048;

  /** HKDF info string for the per-layer key derivation (domain-separated from "garlic-v2"). */
  public static final byte[] HKDF_INFO = "flaschenpost-v2".getBytes(StandardCharsets.US_ASCII);

  /** Layer command: peel and forward the inner packet to the contained next hop. */
  public static final byte CMD_FORWARD = 0x01;

  /** Layer command: final hop — deposit the payload into the OH mailbox. */
  public static final byte CMD_DELIVER = 0x02;

  /**
   * Layer command (MS05, reverse garlic): final hop — deposit the payload into the OH mailbox
   * together with the 16-byte session tag that follows the oh_id.
   */
  public static final byte CMD_DELIVER_TAGGED = 0x03;

  /**
   * Layer command (MS06, R-ACK): final hop — deposit the payload like {@link #CMD_DELIVER} / {@link
   * #CMD_DELIVER_TAGGED} and send a {@code RoutingAck} back via the contained {@link ReturnPath}.
   */
  public static final byte CMD_DELIVER_ACKED = 0x04;

  /**
   * Layer command (T43, channel rendezvous): final hop — store the carried channel-rendezvous
   * KadContent in the DHT on behalf of a DHT-fremd light client. Layer plaintext: {@code [1 cmd][4
   * len][KademliaStore proto]}. The node validates the record ({@code ChannelDht}) and replicates
   * it; there is no response (best-effort, the client verifies via a later lookup).
   */
  public static final byte CMD_RECORD_STORE = 0x05;

  /**
   * Layer command (T43, channel rendezvous): final hop — look the channel-rendezvous record up in
   * the DHT on behalf of a DHT-fremd light client and return it via the contained {@link
   * ReturnPath}. Layer plaintext: {@code [1 cmd][20 kademlia_key][return_path]}, on protocol 24
   * {@code [1 cmd][20 location][32 signer_id][return_path]}. The answer is a reverse-garlic tagged
   * deliver into the client's own OH mailbox (see {@code ReverseGarlic}).
   */
  public static final byte CMD_RECORD_LOOKUP = 0x06;

  /** Length of the reverse-garlic session tag inside a {@link #CMD_DELIVER_TAGGED} layer. */
  public static final int SESSION_TAG_LEN = 16;

  /** The part of a packet in front of the layer body: version + packet_id + next_hop (25). */
  private static final int PREFIX_LEN = 1 + 4 + KademliaId.ID_LENGTH_BYTES;

  private final OnionSuite suite;
  private final int packetId;
  private final KademliaId nextHop;
  private final byte[] nonce;
  private final byte[] ephemeralPub;
  private final byte[] ciphertext;

  private FlaschenpostV2(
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

  /**
   * Length of a layer body prefix: {@code [nonce][ephemeral_pub][4 ciphertext_len]} (48 in protocol
   * 23).
   */
  public static int bodyHeaderLength(OnionSuite suite) {
    return suite.aead().nonceLength() + suite.keyAgreement().publicKeyLength() + 4;
  }

  /** Header length before the ciphertext: version + packet_id + next_hop + body header (73). */
  public static int headerLength(OnionSuite suite) {
    return PREFIX_LEN + bodyHeaderLength(suite);
  }

  /** Maximum ciphertext length (including tag) that fits into a packet (1975). */
  public static int maxCiphertextLength(OnionSuite suite) {
    return suite.cellSize() - headerLength(suite);
  }

  /** Minimum ciphertext length: the tag plus at least the 1-byte layer command (17). */
  public static int minCiphertextLength(OnionSuite suite) {
    return suite.aead().tagLength() + 1;
  }

  /**
   * Parses a Flaschenpost v2 packet of the given suite.
   *
   * @return the parsed packet or {@code null} if the packet is malformed (wrong size, wrong
   *     version, ciphertext length out of bounds)
   */
  public static FlaschenpostV2 parse(OnionSuite suite, byte[] packet) {
    if (packet == null || packet.length != suite.cellSize()) {
      return null;
    }
    ByteBuffer buffer = ByteBuffer.wrap(packet);
    if (buffer.get() != VERSION) {
      return null;
    }
    int packetId = buffer.getInt();
    KademliaId nextHop = KademliaId.fromBuffer(buffer);
    byte[] nonce = new byte[suite.aead().nonceLength()];
    buffer.get(nonce);
    byte[] ephemeralPub = new byte[suite.keyAgreement().publicKeyLength()];
    buffer.get(ephemeralPub);
    int ciphertextLen = buffer.getInt();
    if (ciphertextLen < minCiphertextLength(suite) || ciphertextLen > maxCiphertextLength(suite)) {
      return null;
    }
    byte[] ciphertext = new byte[ciphertextLen];
    buffer.get(ciphertext);
    // remaining bytes are padding and are ignored
    return new FlaschenpostV2(suite, packetId, nextHop, nonce, ephemeralPub, ciphertext);
  }

  /**
   * Assembles a packet of the suite's cell size from a layer body ({@code
   * [nonce][ephemeral_pub][ct_len][ct]} as produced by {@link #encryptLayer} or carried inside a
   * peeled {@code CMD_FORWARD} plaintext) and fills the rest with random padding.
   *
   * @throws IllegalArgumentException if the body does not fit or is too short
   */
  public static byte[] buildPacket(
      OnionSuite suite, int packetId, KademliaId nextHop, byte[] body) {
    int minBodyLen = bodyHeaderLength(suite) + minCiphertextLength(suite);
    int maxBodyLen = suite.cellSize() - PREFIX_LEN;
    if (body.length < minBodyLen || body.length > maxBodyLen) {
      throw new IllegalArgumentException("invalid flaschenpost v2 body length: " + body.length);
    }
    ByteBuffer buffer = ByteBuffer.allocate(suite.cellSize());
    buffer.put(VERSION);
    buffer.putInt(packetId);
    buffer.put(nextHop.getBytes());
    buffer.put(body);
    byte[] padding = new byte[buffer.remaining()];
    SecureRandoms.nextBytes(padding);
    buffer.put(padding);
    return buffer.array();
  }

  /**
   * Encrypts one garlic layer for the given hop: draws a random nonce, generates a fresh ephemeral
   * key pair of the suite's key agreement, derives the AEAD key via the suite's KDF and
   * authenticates the hop's KademliaId as AAD. Reference implementation for the client-side layer
   * construction.
   *
   * @param hopEncryptionKey the hop's static encryption key, a handle of the suite's key agreement
   * @return the layer body {@code [nonce][ephemeral_pub][4 ct_len][ciphertext + tag]}
   * @throws java.security.InvalidKeyException if the hop's key is degenerate or of another
   *     algorithm
   */
  public static byte[] encryptLayer(
      OnionSuite suite, PublicKey hopEncryptionKey, KademliaId hopId, byte[] plaintext)
      throws GeneralSecurityException {
    DiffieHellman keyAgreement = suite.keyAgreement();
    Aead aead = suite.aead();

    // the order of the two draws is part of the frozen golden bytes: nonce first, then the key
    byte[] nonce = SecureRandoms.randomBytes(aead.nonceLength());
    KeyPair ephemeralKey = keyAgreement.generateKeyPair();
    byte[] ephemeralPub = ephemeralKey.publicKey().bytes();

    // a missing hop key is a NullPointerException, and only here: the old code failed inside the
    // key agreement, after both draws
    Objects.requireNonNull(hopEncryptionKey, "hopEncryptionKey");
    byte[] key =
        deriveKey(
            suite, keyAgreement.agree(ephemeralKey.privateKey(), hopEncryptionKey), ephemeralPub);
    byte[] ciphertext = aead.seal(key, nonce, plaintext, hopId.getBytes());

    ByteBuffer body = ByteBuffer.allocate(bodyHeaderLength(suite) + ciphertext.length);
    body.put(nonce);
    body.put(ephemeralPub);
    body.putInt(ciphertext.length);
    body.put(ciphertext);
    return body.array();
  }

  /**
   * Decrypts this packet's layer with our static encryption key (a handle of the key agreement of
   * the suite the packet was parsed with). The AAD is the packet's {@code next_hop}, so this only
   * succeeds on the relay the layer was encrypted for.
   *
   * @throws im.redpanda.crypto.AeadAuthenticationException if the layer is not encrypted to us or
   *     was tampered with — the caller must drop the packet silently
   * @throws java.security.InvalidKeyException if the layer's ephemeral key is malformed or
   *     degenerate — the caller must drop the packet silently
   */
  public byte[] decryptLayer(PrivateKey encryptionKey) throws GeneralSecurityException {
    Objects.requireNonNull(encryptionKey, "encryptionKey");
    DiffieHellman keyAgreement = suite.keyAgreement();
    byte[] key =
        deriveKey(
            suite,
            keyAgreement.agree(encryptionKey, keyAgreement.publicKey(ephemeralPub)),
            ephemeralPub);
    return suite.aead().open(key, nonce, ciphertext, nextHop.getBytes());
  }

  /** {@code HKDF(ikm = shared secret, salt = ephemeral public key, info = "flaschenpost-v2")}. */
  private static byte[] deriveKey(
      OnionSuite suite, byte[] sharedSecret, byte[] ephemeralPublicKey) {
    Kdf kdf = suite.kdf();
    return kdf.expand(
        kdf.extract(ephemeralPublicKey, sharedSecret), HKDF_INFO, suite.aead().keyLength());
  }

  /**
   * The values the layer's sender fixed inside the authenticated layer: {@code
   * [ephemeral_pub][nonce]} (lengths from the suite). Both feed the AEAD (key derivation salt and
   * nonce). Used as the layer dedup key in {@link GarlicRouter}.
   */
  byte[] layerReplayKey() {
    byte[] key = new byte[ephemeralPub.length + nonce.length];
    System.arraycopy(ephemeralPub, 0, key, 0, ephemeralPub.length);
    System.arraycopy(nonce, 0, key, ephemeralPub.length, nonce.length);
    return key;
  }

  public int getPacketId() {
    return packetId;
  }

  public KademliaId getNextHop() {
    return nextHop;
  }
}
