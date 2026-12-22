package im.redpanda.routing;

import im.redpanda.core.*;
import im.redpanda.crypto.AeadAuthenticationException;
import im.redpanda.crypto.DiffieHellman;
import im.redpanda.crypto.Kdf;
import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.suite.OnionSuite;
import im.redpanda.crypto.suite.Protocol23Suites;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.NodeId;
import im.redpanda.identity.crypt.SecureRandoms;
import im.redpanda.ops.Log;
import java.nio.ByteBuffer;
import java.security.GeneralSecurityException;
import java.security.InvalidKeyException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * Garlic message v2 (MS03): authenticated encryption with AES-256-GCM, ephemeral X25519 key
 * exchange and HKDF-SHA256 key derivation.
 *
 * <p>The algorithms and every length that follows from them (nonce, ephemeral public key, tag, AEAD
 * key) come from the {@link OnionSuite} the message is built or parsed with (MS-CA §8); the public
 * constructors use the one onion suite of protocol 23, whose numbers are shown here.
 *
 * <p>Wire format:
 *
 * <pre>
 * [1  version/GMType = 0x02]
 * [4  totalLen (bytes after this field)]
 * [20 destination KademliaId]
 * [12 nonce (random)]
 * [32 ephemeral X25519 public key]
 * [4  ciphertextLen]
 * [N  ciphertext + 16-byte GCM tag]
 * </pre>
 *
 * <p>Key derivation: {@code key = HKDF-SHA256(ikm = X25519(ephemeralPriv, targetEncPub), salt =
 * ephemeralPub, info = "garlic-v2")}. The AAD is the 20-byte destination KademliaId, binding the
 * ciphertext to its intended recipient. There is no separate signature anymore — the GCM tag
 * authenticates the message; a tampered ciphertext fails with {@link AeadAuthenticationException}
 * and the packet is dropped.
 */
public class GarlicMessage extends Flaschenpost {

  public static final byte VERSION = 0x02;
  public static final byte[] HKDF_INFO = "garlic-v2".getBytes();

  /**
   * Deepest garlic layer of a received packet that is still handled: the outermost layer has depth
   * 1, a layer nested in it depth 2, and so on; {@link GMParser} drops a deeper garlic layer before
   * storing, decrypting or forwarding it. The deepest legitimate nesting on one node today is 2: a
   * hop of PeerPerformanceTestGarlicMessageJob decrypts its layer at depth 1 and forwards the next
   * hop's layer found in it at depth 2. 4 leaves headroom while limiting how many decrypted layers
   * one packet can make this node keep (each is held in the {@link GMStoreManager} dedup store).
   */
  static final int MAX_NESTING_DEPTH = 4;

  /** The onion suite this message is encrypted with; all crypto lengths are read from it. */
  private final OnionSuite suite;

  /**
   * The static encryption key of the target {@link im.redpanda.transport.Peer}/{@link
   * im.redpanda.routing.graph.Node}, read when the message is encrypted; only used for the creation
   * process.
   */
  private Supplier<PublicKey> targetsEncryptionKey;

  /**
   * The ephemeral private key used for encryption. It is never reused: there is always a new
   * ephemeral key for every new garlic message.
   */
  private PrivateKey ephemeralKey;

  /** The public part of the ephemeral key (sent on the wire; 32 bytes in protocol 23). */
  private byte[] ephemeralPublicKey;

  /** Random AEAD nonce (12 bytes in protocol 23). */
  private byte[] nonce;

  /** The Content of the GarlicMessage is a List of other GMContent objects. */
  private final ArrayList<GMContent> nestedMessages;

  /** ciphertext including the AEAD tag (16 bytes in protocol 23) */
  private byte[] encryptedInformation;

  /** Nesting depth of this layer in the received packet, see {@link #MAX_NESTING_DEPTH}. */
  private int nestingDepth = 1;

  /** A new message for the given node, encrypted with the onion suite of protocol 23. */
  public GarlicMessage(ServerContext serverContext, NodeId targetsNodeId) {
    this(
        Protocol23Suites.onion(),
        serverContext,
        targetsNodeId.getKademliaId(),
        targetsNodeId::encryptionPublicKey);
  }

  /**
   * A new message for {@code destination}, encrypted with the given suite.
   *
   * @param targetsEncryptionKey the destination's static encryption key, a handle of the suite's
   *     key agreement; it is read when the message is encrypted, not here
   */
  GarlicMessage(
      OnionSuite suite,
      ServerContext serverContext,
      KademliaId destination,
      Supplier<PublicKey> targetsEncryptionKey) {
    super(serverContext, destination);

    this.suite = suite;
    this.targetsEncryptionKey = targetsEncryptionKey;
    this.nestedMessages = new ArrayList<>();
    // the order of the two draws is part of the frozen golden bytes: nonce first, then the key
    this.nonce = SecureRandoms.randomBytes(suite.aead().nonceLength());
    KeyPair ephemeral = suite.keyAgreement().generateKeyPair();
    this.ephemeralKey = ephemeral.privateKey();
    this.ephemeralPublicKey = ephemeral.publicKey().bytes();
  }

  /** Parses a received message of the onion suite of protocol 23. */
  public GarlicMessage(ServerContext serverContext, byte[] bytes) {
    this(Protocol23Suites.onion(), serverContext, bytes);
  }

  /** Parses a received message of the given suite. */
  GarlicMessage(OnionSuite suite, ServerContext serverContext, byte[] bytes) {
    super(serverContext);

    this.suite = suite;
    setContent(bytes);

    ByteBuffer buffer = ByteBuffer.wrap(bytes);

    byte version = buffer.get();
    if (version != VERSION) {
      throw new RuntimeException("Unsupported garlic message version: " + version);
    }

    int overallByteLen = buffer.getInt();

    if (overallByteLen != buffer.remaining()) {
      throw new RuntimeException(
          "Warning, length of gm content wrong: " + overallByteLen + " " + buffer.remaining());
    }

    destination = KademliaId.fromBuffer(buffer);

    nonce = new byte[suite.aead().nonceLength()];
    buffer.get(nonce);

    ephemeralPublicKey = new byte[suite.keyAgreement().publicKeyLength()];
    buffer.get(ephemeralPublicKey);

    int encryptedLength = buffer.getInt();
    if (encryptedLength < suite.aead().tagLength() || encryptedLength > buffer.remaining()) {
      throw new RuntimeException("invalid garlic message ciphertext length: " + encryptedLength);
    }
    encryptedInformation = new byte[encryptedLength];
    buffer.get(encryptedInformation);

    nestedMessages = new ArrayList<>();
  }

  public void addGMContent(GMContent gmContent) {
    nestedMessages.add(gmContent);
  }

  public List<GMContent> getGMContent() {
    return nestedMessages;
  }

  /**
   * Encrypts the nested contents for the destination and sets the wire bytes as content.
   *
   * @throws IllegalStateException if the layer cannot be encrypted, e.g. the destination's
   *     encryption key is degenerate; the {@link GeneralSecurityException} is the cause
   */
  @Override
  protected void computeContent() {

    int bytesForContent = 0;
    for (GMContent c : nestedMessages) {
      bytesForContent += 4;
      bytesForContent += c.getContent().length;
    }

    ByteBuffer contentToEncrypt = ByteBuffer.allocate(4 + bytesForContent);
    contentToEncrypt.putInt(nestedMessages.size());
    for (GMContent c : nestedMessages) {
      byte[] content = c.getContent();
      contentToEncrypt.putInt(content.length);
      contentToEncrypt.put(content);
    }

    if (contentToEncrypt.position() != contentToEncrypt.limit()) {
      throw new RuntimeException(
          "contentToEncrypt has wrong size: "
              + contentToEncrypt.position()
              + " "
              + contentToEncrypt.limit());
    }

    try {
      byte[] encryptedBytes =
          sealLayer(
              suite,
              ephemeralKey,
              ephemeralPublicKey,
              targetsEncryptionKey.get(),
              nonce,
              contentToEncrypt.array(),
              destination.getBytes());

      int overallLength =
          1
              + 4
              + KademliaId.ID_LENGTH_BYTES
              + nonce.length
              + ephemeralPublicKey.length
              + 4
              + encryptedBytes.length;

      ByteBuffer encryptedAndAuthenticatedBytes = ByteBuffer.allocate(overallLength);
      encryptedAndAuthenticatedBytes.put(getGMType().getId());
      encryptedAndAuthenticatedBytes.putInt(overallLength - 1 - 4);
      encryptedAndAuthenticatedBytes.put(destination.getBytes());
      encryptedAndAuthenticatedBytes.put(nonce);
      encryptedAndAuthenticatedBytes.put(ephemeralPublicKey);
      encryptedAndAuthenticatedBytes.putInt(encryptedBytes.length);
      encryptedAndAuthenticatedBytes.put(encryptedBytes);

      if (encryptedAndAuthenticatedBytes.position() != encryptedAndAuthenticatedBytes.limit()) {
        throw new RuntimeException(
            "garlic message content has wrong size: "
                + encryptedAndAuthenticatedBytes.position()
                + " "
                + encryptedAndAuthenticatedBytes.limit());
      }

      this.encryptedInformation = encryptedBytes;
      setContent(encryptedAndAuthenticatedBytes.array());

    } catch (GeneralSecurityException e) {
      // Fail where the layer cannot be built (e.g. the destination's encryption key is
      // degenerate) instead of leaving the content null for a later caller. The job that builds
      // the message ends in Job.run(), which reports it and calls done(). A missing (null) key
      // stays the NullPointerException of sealLayer: a programming error, not a bad key.
      throw new IllegalStateException(
          "cannot encrypt garlic message for destination " + destination, e);
    }
  }

  /**
   * Encrypts one garlic layer: {@code key = KDF(ikm = agree(ephemeralKey, recipientKey), salt =
   * ephemeralPublicKey, info = "garlic-v2")}, then AEAD over the plaintext with {@code aad}.
   *
   * @param ephemeralKey the sender's ephemeral private key for this message
   * @param ephemeralPublicKey its public encoding as it goes on the wire
   * @param recipientKey the recipient's static encryption key
   * @return ciphertext and tag, {@code plaintext.length + suite.aead().tagLength()} bytes
   * @throws InvalidKeyException if the recipient's key is degenerate or of another algorithm
   */
  static byte[] sealLayer(
      OnionSuite suite,
      PrivateKey ephemeralKey,
      byte[] ephemeralPublicKey,
      PublicKey recipientKey,
      byte[] nonce,
      byte[] plaintext,
      byte[] aad)
      throws GeneralSecurityException {
    Objects.requireNonNull(recipientKey, "recipientKey");
    byte[] key =
        deriveKey(
            suite, suite.keyAgreement().agree(ephemeralKey, recipientKey), ephemeralPublicKey);
    return suite.aead().seal(key, nonce, plaintext, aad);
  }

  /**
   * Decrypts one garlic layer; the counterpart of {@link #sealLayer}.
   *
   * @param ownKey the recipient's static encryption private key
   * @param ephemeralPublicKey the sender's ephemeral public key as received
   * @throws AeadAuthenticationException if the ciphertext was tampered with, was sealed for another
   *     key or under another {@code aad}
   * @throws InvalidKeyException if the ephemeral key is malformed or degenerate
   */
  static byte[] openLayer(
      OnionSuite suite,
      PrivateKey ownKey,
      byte[] ephemeralPublicKey,
      byte[] nonce,
      byte[] ciphertextAndTag,
      byte[] aad)
      throws GeneralSecurityException {
    Objects.requireNonNull(ownKey, "ownKey");
    DiffieHellman keyAgreement = suite.keyAgreement();
    byte[] key =
        deriveKey(
            suite,
            keyAgreement.agree(ownKey, keyAgreement.publicKey(ephemeralPublicKey)),
            ephemeralPublicKey);
    return suite.aead().open(key, nonce, ciphertextAndTag, aad);
  }

  private static byte[] deriveKey(
      OnionSuite suite, byte[] sharedSecret, byte[] ephemeralPublicKey) {
    Kdf kdf = suite.kdf();
    return kdf.expand(
        kdf.extract(ephemeralPublicKey, sharedSecret), HKDF_INFO, suite.aead().keyLength());
  }

  void setNestingDepth(int nestingDepth) {
    this.nestingDepth = nestingDepth;
  }

  protected void tryParseContent() {
    if (isTargetedToUs()) {
      parseContent();
    }
  }

  protected void parseContent() {

    if (!isTargetedToUs()) {
      throw new RuntimeException(
          "We can not decrypt this garlic message since it is not targeted to us!");
    }

    try {
      byte[] plaintext = decryptPayload();
      if (!isWellFormedNestedContent(plaintext)) {
        Log.put("garlic message with malformed nested content, dropping packet...", 50);
        return;
      }

      // only a completely well-formed plaintext gets here, so no entry is processed for a
      // packet that is dropped; entries are copied one at a time, so at most one copy is alive
      ByteBuffer buffer = ByteBuffer.wrap(plaintext);
      int count = buffer.getInt();
      for (int i = 0; i < count; i++) {
        int length = buffer.getInt();
        int start = buffer.position();
        byte[] entry = Arrays.copyOfRange(plaintext, start, start + length);
        buffer.position(start + length);
        GMContent parsed = GMParser.parse(serverContext, entry, nestingDepth + 1);
        addGMContent(parsed);
      }

    } catch (InvalidKeyException e) {
      // degenerate ephemeral X25519 key (RFC 7748 contributory-behaviour check of the key
      // agreement port): remotely triggerable, so drop it as quietly as a bad GCM tag rather
      // than reporting one Sentry event per packet
      Log.put("garlic message with a degenerate ephemeral key, dropping packet...", 50);
    } catch (AeadAuthenticationException e) {
      // authentication failed: tampered ciphertext, wrong recipient binding (AAD) or wrong key —
      // drop the packet without parsing anything
      Log.put("garlic message authentication failed, dropping packet...", 50);
    } catch (GeneralSecurityException e) {
      // Log.sentry already logs the throwable; the extra printStackTrace only duplicated it on
      // stdout, outside log4j's file appender.
      Log.sentry(e);
    }
  }

  /**
   * Checks that a decrypted plaintext {@code [4 count]([4 len][len bytes])*} is well-formed,
   * without allocating or parsing any entry.
   *
   * @return {@code false} if the plaintext is shorter than the count, a count or length is negative
   *     or exceeds the remaining bytes, or bytes are left over after the last entry
   */
  static boolean isWellFormedNestedContent(byte[] plaintext) {
    ByteBuffer buffer = ByteBuffer.wrap(plaintext);
    if (buffer.remaining() < 4) {
      return false;
    }
    int count = buffer.getInt();
    // every entry needs at least its 4-byte length
    if (count < 0 || count > buffer.remaining() / 4) {
      return false;
    }
    for (int i = 0; i < count; i++) {
      if (buffer.remaining() < 4) {
        return false;
      }
      int length = buffer.getInt();
      if (length < 0 || length > buffer.remaining()) {
        return false;
      }
      buffer.position(buffer.position() + length);
    }
    return !buffer.hasRemaining();
  }

  /**
   * Decrypts the payload with our own static encryption key.
   *
   * @throws AeadAuthenticationException if the ciphertext was tampered with or not targeted to us
   */
  byte[] decryptPayload() throws GeneralSecurityException {
    return decryptPayload(serverContext.getNodeId().encryptionPrivateKey());
  }

  /**
   * Decrypts the payload with the given static encryption key, a handle of the key agreement of
   * this message's suite.
   *
   * @throws AeadAuthenticationException if the ciphertext was tampered with or not targeted to that
   *     key
   */
  byte[] decryptPayload(PrivateKey ownKey) throws GeneralSecurityException {
    return openLayer(
        suite, ownKey, ephemeralPublicKey, nonce, encryptedInformation, destination.getBytes());
  }

  @Override
  public GMType getGMType() {
    return GMType.GARLIC_MESSAGE;
  }

  /**
   * Two garlic messages are equal if they are the same layer as addressed on the wire: same
   * destination, ephemeral public key, nonce and ciphertext. This is the dedup key of the {@link
   * GMStoreManager}; the destination is part of it so that a copy carrying another destination does
   * not mark the genuine layer as already seen.
   */
  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }

    GarlicMessage that = (GarlicMessage) o;

    if (!Objects.equals(destination, that.destination)) {
      return false;
    }
    if (!Arrays.equals(ephemeralPublicKey, that.ephemeralPublicKey)) {
      return false;
    }
    if (!Arrays.equals(nonce, that.nonce)) {
      return false;
    }
    return Arrays.equals(encryptedInformation, that.encryptedInformation);
  }

  @Override
  public int hashCode() {
    int result = Objects.hashCode(destination);
    result = 31 * result + Arrays.hashCode(ephemeralPublicKey);
    result = 31 * result + Arrays.hashCode(nonce);
    result = 31 * result + Arrays.hashCode(encryptedInformation);
    return result;
  }
}
