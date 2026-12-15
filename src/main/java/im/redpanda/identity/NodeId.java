package im.redpanda.identity;

import im.redpanda.crypto.DiffieHellman;
import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.Signer;
import im.redpanda.crypto.Verifier;
import im.redpanda.crypto.suite.Protocol23Suites;
import im.redpanda.identity.crypt.CryptoUtils;
import im.redpanda.identity.crypt.Sha256Hash;
import java.nio.ByteBuffer;
import java.security.InvalidKeyException;
import java.util.Arrays;
import org.bouncycastle.crypto.params.X25519PrivateKeyParameters;
import org.bouncycastle.crypto.params.X25519PublicKeyParameters;

/**
 * MS03 node identity: a dual keypair with strict key separation.
 *
 * <ul>
 *   <li><b>Signing</b>: Ed25519 — node identity, message/content signatures (64-byte deterministic
 *       signatures).
 *   <li><b>Encryption</b>: X25519 — Diffie-Hellman key exchange (garlic messages, TCP v23 session
 *       keys).
 * </ul>
 *
 * <p>The {@link KademliaId} is derived from the SHA-256 of the 32-byte Ed25519 verify key. HashCash
 * makes the computation of many valid identities expensive: the double SHA-256 of the verify key
 * must start with at least {@link #POW_MIN_LEADING_ZERO_BITS} zero bits.
 *
 * <p>Export formats (MS03 wire formats):
 *
 * <pre>
 * public  (64 bytes):  [32 verifyKey][32 encryptionPubKey]
 * private (128 bytes): [32 signingKey][32 verifyKey][32 encryptionKey][32 encryptionPubKey]
 * </pre>
 *
 * <p>MS-CA phase 1: the keys are held as opaque handles of the crypto ports and every key operation
 * runs through the ports — the signature scheme for the Ed25519 pair, the key agreement of the
 * onion suite for the X25519 pair (the encryption key is the node's static onion key; the transport
 * uses its public half only as a public HKDF salt). Protocol 23 has exactly one of each, which is
 * what {@link Protocol23Suites} stands for; the ports are looked up at each use, never in a static
 * initialiser, so loading this class does not build the crypto registry.
 */
public class NodeId {

  /** Public export length: 32-byte Ed25519 verify key + 32-byte X25519 encryption key. */
  public static final int PUBLIC_KEYLEN = 64;

  /** Private export length: both private keys with their public counterparts. */
  public static final int PRIVATE_KEYLEN = 128;

  /** Ed25519 signatures are always 64 bytes (no DER encoding). */
  public static final int SIGNATURE_LEN = 64;

  /** Length of a single key component (Ed25519/X25519 keys are 32 bytes each). */
  public static final int KEY_COMPONENT_LEN = 32;

  /** HashCash: required leading zero bits of SHA256d(verifyKey) — Tier 0. */
  public static final int POW_MIN_LEADING_ZERO_BITS = 8;

  /**
   * System property that skips the HashCash proof of work in {@link #NodeId()} (default off). Set
   * by the Surefire configuration in pom.xml so unit tests do not grind keys; never set it on a
   * real node.
   */
  public static final String HASHCASH_SKIP_PROPERTY = "redpanda.hashcash.skip";

  /** "No domain separation label": the seed is expanded exactly as the algorithm defines it. */
  private static final byte[] NO_LABEL = new byte[0];

  // transient: keeps reflective serialisers (Gson without NodeIdTypeAdapter) from writing the
  // private keys out as plain JSON and from building key handles out of foreign JSON past the
  // port checks; persistence goes through NodeIdCodec / NodeIdTypeAdapter only. NodeId is not
  // Serializable, so this has no other effect.
  private transient PrivateKey signingKey;
  private transient PublicKey verifyKey;
  private transient PrivateKey encryptionKey;
  private transient PublicKey encryptionPubKey;

  // transient as well: with keys it is only a cache of SHA-256(verifyKey), and a reflective
  // round trip must not graft a foreign id onto the freshly generated keys of the public
  // no-argument constructor (an object equal to the original whose keys do not match its id).
  transient KademliaId kademliaId;

  private NodeId(
      PrivateKey signingKey,
      PublicKey verifyKey,
      PrivateKey encryptionKey,
      PublicKey encryptionPubKey) {
    this.signingKey = signingKey;
    this.verifyKey = verifyKey;
    this.encryptionKey = encryptionKey;
    this.encryptionPubKey = encryptionPubKey;
  }

  private NodeId(KeyPair signing, KeyPair encryption) {
    this(
        signing.privateKey(), signing.publicKey(), encryption.privateKey(), encryption.publicKey());
  }

  private static Signer signer() {
    return Protocol23Suites.signature().signer();
  }

  private static Verifier verifier() {
    return Protocol23Suites.signature().verifier();
  }

  /** The key agreement the X25519 identity encryption key belongs to. */
  private static DiffieHellman keyAgreement() {
    return Protocol23Suites.onion().keyAgreement();
  }

  /**
   * Fails unless the cryptography an identity needs is available, i.e. the crypto registry can be
   * built. Draws no randomness and touches no key. For callers that must tell "the crypto is
   * missing" apart from "the key material is bad" (an unreadable identity file).
   *
   * @throws IllegalStateException if the crypto registry could not be built
   */
  public static void requireCryptoAvailable() {
    signer();
    verifier();
    keyAgreement();
  }

  /** Obtains a NodeId object from a given KademliaId, the keys are unknown. */
  public NodeId(KademliaId kademliaId) {
    this.kademliaId = kademliaId;
  }

  /**
   * Generates a new NodeId with a fresh random dual keypair satisfying the HashCash requirement
   * (skipped when {@link #HASHCASH_SKIP_PROPERTY} is {@code true}, i.e. in unit tests).
   */
  public NodeId() {
    while (true) {
      NodeId candidate = generateWithSimpleKey();
      this.signingKey = candidate.signingKey;
      this.verifyKey = candidate.verifyKey;
      this.encryptionKey = candidate.encryptionKey;
      this.encryptionPubKey = candidate.encryptionPubKey;

      if (Boolean.getBoolean(HASHCASH_SKIP_PROPERTY) || checkValid()) {
        break;
      }
    }
  }

  /**
   * Generates a new NodeId with a new random key without the HashCash requirement. The order of the
   * two random draws is part of the pinned behaviour: the signing key first, then the encryption
   * key.
   */
  public static NodeId generateWithSimpleKey() {
    KeyPair signing = signer().generateKeyPair();
    KeyPair encryption = keyAgreement().generateKeyPair();
    return new NodeId(signing, encryption);
  }

  /**
   * Deterministically derives a NodeId from a 32-byte seed: the Ed25519 signing key is the seed
   * itself, the X25519 encryption key is SHA-256 of the seed (key separation). Same seed → same
   * NodeId on every node. Used for the self-certifying OH announce records (see {@code OhDht}).
   */
  public static NodeId fromSeed(byte[] seed) {
    if (seed == null || seed.length != KEY_COMPONENT_LEN) {
      throw new IllegalArgumentException("seed must be exactly 32 bytes");
    }
    KeyPair signing = signer().deriveKeyPair(seed, NO_LABEL);
    KeyPair encryption = keyAgreement().deriveKeyPair(Sha256Hash.create(seed).getBytes(), NO_LABEL);
    return new NodeId(signing, encryption);
  }

  /**
   * Checks if this NodeId satisfies the HashCash requirement: the double SHA-256 of the 32-byte
   * verify key starts with at least {@link #POW_MIN_LEADING_ZERO_BITS} zero bits.
   */
  public boolean checkValid() {
    Sha256Hash sha256Hash = Sha256Hash.createDouble(verifyKey.bytes());
    return CryptoUtils.countLeadingZeroBits(sha256Hash.getBytes()) >= POW_MIN_LEADING_ZERO_BITS;
  }

  public boolean hasPrivate() {
    return signingKey != null;
  }

  public boolean hasKey() {
    return verifyKey != null;
  }

  /** The KademliaId is the SHA-256 of the 32-byte Ed25519 verify key (first 20 bytes). */
  public KademliaId getKademliaId() {
    if (kademliaId == null) {
      kademliaId = fromVerifyKey(verifyKey.bytes());
    }
    return kademliaId;
  }

  private static KademliaId fromVerifyKey(byte[] verifyKeyBytes) {
    return KademliaId.fromFirstBytes(Sha256Hash.create(verifyKeyBytes).getBytes());
  }

  /** Exports the public keys: {@code [32 verifyKey][32 encryptionPubKey]}. */
  public byte[] exportPublic() {
    ByteBuffer buffer = ByteBuffer.allocate(PUBLIC_KEYLEN);
    buffer.put(verifyKey.bytes());
    buffer.put(encryptionPubKey.bytes());
    return buffer.array();
  }

  /**
   * Exports both keypairs: {@code [32 signingKey][32 verifyKey][32 encryptionKey][32
   * encryptionPubKey]}.
   */
  public byte[] exportWithPrivate() {
    if (!hasPrivate()) {
      throw new IllegalStateException("this NodeId has no private keys to export!");
    }
    ByteBuffer buffer = ByteBuffer.allocate(PRIVATE_KEYLEN);
    buffer.put(signingKey.bytes());
    buffer.put(verifyKey.bytes());
    buffer.put(encryptionKey.bytes());
    buffer.put(encryptionPubKey.bytes());
    return buffer.array();
  }

  /**
   * Imports a 64-byte public export.
   *
   * @throws IllegalArgumentException if the length is wrong or the first half is not a valid
   *     Ed25519 public key encoding (message {@code "invalid public key"}); every caller that reads
   *     untrusted bytes catches exactly this type
   */
  public static NodeId importPublic(byte[] bytes) {
    if (bytes == null || bytes.length != PUBLIC_KEYLEN) {
      throw new IllegalArgumentException(
          "public NodeId export must be exactly " + PUBLIC_KEYLEN + " bytes");
    }
    PublicKey verify;
    try {
      verify = verifier().publicKey(Arrays.copyOfRange(bytes, 0, KEY_COMPONENT_LEN));
    } catch (InvalidKeyException e) {
      throw new IllegalArgumentException("invalid public key", e);
    }
    PublicKey encryption;
    try {
      encryption = keyAgreement().publicKey(Arrays.copyOfRange(bytes, KEY_COMPONENT_LEN, 64));
    } catch (InvalidKeyException e) {
      // any 32 bytes are an X25519 public key encoding, so only a wrong length could end up here
      throw new IllegalArgumentException("invalid encryption public key", e);
    }
    return new NodeId(null, verify, null, encryption);
  }

  /**
   * Imports a 128-byte private export.
   *
   * <p>The length guard is the contract of this method, not a defect: every caller that reads
   * untrusted bytes (the settings/peer files via {@code NodeIdCodec}, the updater key file) checks
   * the length itself and converts the exception. Sonar's dataflow engine started flagging the
   * {@code throw} as reachable once T117 removed {@code readObject()}, the only in-class caller
   * whose argument length it could constrain — hence the NOSONAR.
   */
  public static NodeId importWithPrivate(byte[] bytes) {
    if (bytes == null || bytes.length != PRIVATE_KEYLEN) {
      String message = "private NodeId export must be exactly " + PRIVATE_KEYLEN + " bytes";
      throw new IllegalArgumentException(message); // NOSONAR (javabugs:S6416): see the javadoc
    }
    KeyPair signing;
    KeyPair encryption;
    try {
      signing = signer().keyPairFromPrivate(Arrays.copyOfRange(bytes, 0, 32));
      encryption = keyAgreement().keyPairFromPrivate(Arrays.copyOfRange(bytes, 64, 96));
    } catch (InvalidKeyException e) {
      // any 32 bytes are a private key of either algorithm, so only a wrong length could end up
      // here
      throw new IllegalArgumentException("invalid private key", e);
    }

    if (!Arrays.equals(signing.publicKey().bytes(), Arrays.copyOfRange(bytes, 32, 64))
        || !Arrays.equals(encryption.publicKey().bytes(), Arrays.copyOfRange(bytes, 96, 128))) {
      throw new IllegalArgumentException("public keys in private export do not match private keys");
    }
    return new NodeId(signing, encryption);
  }

  /** Signs the bytes with Ed25519 — deterministic 64-byte signature (no hashing beforehand). */
  public byte[] sign(byte[] bytesToSign) {
    if (!hasPrivate()) {
      throw new RuntimeException(
          "this NodeId can not be used for signing since there is no private key!");
    }
    try {
      return signer().sign(signingKey, bytesToSign);
    } catch (InvalidKeyException e) {
      // the handle was produced by this very signer, so it cannot be rejected
      throw new IllegalStateException("signing key rejected by its own signer", e);
    }
  }

  /** Verifies an Ed25519 signature (64 bytes) over the given bytes. */
  public boolean verify(byte[] bytesToVerify, byte[] signature) {
    if (verifyKey == null || signature == null || signature.length != SIGNATURE_LEN) {
      return false;
    }
    // the port never throws for bad input (null message, malformed signature): it answers false
    return verifier().verify(verifyKey, bytesToVerify, signature);
  }

  /** The 32-byte Ed25519 verify key. */
  public byte[] getVerifyKeyBytes() {
    return verifyKey.bytes();
  }

  /**
   * The X25519 identity encryption public key (the node's static onion key) as a handle for the key
   * agreement port, or {@code null} if this NodeId has no keys.
   */
  public PublicKey encryptionPublicKey() {
    return encryptionPubKey;
  }

  /**
   * The X25519 identity encryption private key as a handle for the key agreement port, or {@code
   * null} if this NodeId has no private keys.
   */
  public PrivateKey encryptionPrivateKey() {
    return encryptionKey;
  }

  /**
   * The 32-byte X25519 identity encryption public key, i.e. the second half of {@link
   * #exportPublic()}.
   */
  public byte[] getEncryptionPublicKeyBytes() {
    return encryptionPubKey.bytes();
  }

  /**
   * BouncyCastle view of {@link #encryptionPublicKey()}, built on demand.
   *
   * @deprecated use {@link #encryptionPublicKey()} or {@link #getEncryptionPublicKeyBytes()}
   */
  @Deprecated
  public X25519PublicKeyParameters getEncryptionPubKey() { // bridge until T189 step 07
    return encryptionPubKey == null
        ? null
        : new X25519PublicKeyParameters(encryptionPubKey.bytes(), 0);
  }

  /**
   * BouncyCastle view of {@link #encryptionPrivateKey()}, built on demand.
   *
   * @deprecated use {@link #encryptionPrivateKey()}
   */
  @Deprecated
  public X25519PrivateKeyParameters getEncryptionKey() { // bridge until T189 step 07
    return encryptionKey == null ? null : new X25519PrivateKeyParameters(encryptionKey.bytes(), 0);
  }

  /**
   * Sets the keys of this object from another NodeId if not already provided and checks that the
   * keys fit to the already provided KademliaId.
   */
  public void setKeys(NodeId source) throws KeypairDoesNotMatchException {
    if (this.verifyKey != null) {
      throw new RuntimeException("keys are already set for this NodeId!");
    }
    if (source == null || !source.hasKey()) {
      throw new RuntimeException("provided NodeId must contain keys when setting NodeId keys!");
    }
    if (kademliaId == null) {
      throw new RuntimeException("To check the keys there has to be already a known KademliaId!");
    }
    if (!source.getKademliaId().equals(this.kademliaId)) {
      throw new KeypairDoesNotMatchException();
    }
    this.signingKey = source.signingKey;
    this.verifyKey = source.verifyKey;
    this.encryptionKey = source.encryptionKey;
    this.encryptionPubKey = source.encryptionPubKey;
  }

  public static class KeypairDoesNotMatchException extends Exception {}

  /** Two NodeId are equal if their KademliaId is equal. */
  @Override
  public boolean equals(Object obj) {
    if (this == obj) {
      return true;
    }
    if (obj instanceof NodeId id) {
      return getKademliaId().equals(id.getKademliaId());
    }
    return false;
  }

  @Override
  public int hashCode() {
    return getKademliaId().hashCode();
  }

  @Override
  public String toString() {
    return getKademliaId().toString();
  }
}
