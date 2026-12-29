package im.redpanda.crypto.identity;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.Digest;
import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.SignatureBlock;
import im.redpanda.crypto.proto.CryptoProtoCodec;
import im.redpanda.crypto.proto.MalformedCryptoMessageException;
import im.redpanda.crypto.proto.TypedKey;
import im.redpanda.crypto.suite.SignatureSet;
import im.redpanda.crypto.suite.SuiteRegistry;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.InvalidKeyException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The immutable keys of a direct identity (SPEC-crypto-agility §3.3): a typed key set without a
 * bundle, as used for mailbox auth, DHT record signers and group members.
 *
 * <pre>
 * tlv       = for each key, ascending AlgId: u16(alg_id) || u16(len) || key
 * signer_id = SHA-256("rp-direct-identity-v1" || tlv)
 * </pre>
 *
 * <p>An instance holds exactly one valid key for every algorithm of the registry's signature set
 * S-C.
 */
public final class DirectIdentity {

  private static final String SIGNATURE_SET_NAME = "S-C";

  private static final byte[] SIGNER_ID_PREFIX =
      "rp-direct-identity-v1".getBytes(StandardCharsets.US_ASCII);

  private final SignatureSet signatureSet;
  private final Map<AlgId, PublicKey> keys;
  private final byte[] tlv;
  private final byte[] signerId;

  private DirectIdentity(SuiteRegistry registry, SignatureSet set, List<PublicKey> checkedKeys) {
    this.signatureSet = set;
    Map<AlgId, PublicKey> byAlgorithm = new LinkedHashMap<>();
    checkedKeys.forEach(key -> byAlgorithm.put(key.algId(), key));
    this.keys = byAlgorithm;
    this.tlv = KeyTlv.encode(checkedKeys);
    Digest digest = registry.fixedPurposeDigest("fingerprint").orElseThrow();
    ByteBuffer input = ByteBuffer.allocate(SIGNER_ID_PREFIX.length + tlv.length);
    input.put(SIGNER_ID_PREFIX).put(tlv);
    this.signerId = digest.hash(input.array());
  }

  /** The algorithms a direct identity of this registry has, one key each. */
  static SignatureSet signatureSetOf(SuiteRegistry registry) {
    return registry.signatureSet(SIGNATURE_SET_NAME).orElseThrow();
  }

  /**
   * The identity of these keys.
   *
   * @param publicKeys one key per algorithm of the set, strictly ascending
   * @throws InvalidKeyException if the algorithms are not exactly those of the set in that order,
   *     or a key is not a valid public key of its algorithm
   */
  public static DirectIdentity of(SuiteRegistry registry, List<PublicKey> publicKeys)
      throws InvalidKeyException {
    SignatureSet set = signatureSetOf(registry);
    List<SignatureSet.Member> members = set.members();
    requireCount(publicKeys.size(), members.size());
    List<PublicKey> checked = new ArrayList<>(members.size());
    for (int i = 0; i < members.size(); i++) {
      PublicKey key = publicKeys.get(i);
      SignatureSet.Member member = members.get(i);
      if (!member.algId().equals(key.algId())) {
        throw new InvalidKeyException("a direct identity has exactly the keys of " + set);
      }
      if (key.length() != member.verifier().publicKeyLength()) {
        throw new InvalidKeyException("wrong length of a key of " + key.algId());
      }
      checked.add(member.verifier().publicKey(key.bytes()));
    }
    return new DirectIdentity(registry, set, checked);
  }

  /**
   * The identity of the typed keys of a message, with the rules of {@link #of}.
   *
   * @throws InvalidKeyException if the keys do not form a direct identity
   */
  public static DirectIdentity fromProto(SuiteRegistry registry, List<TypedKey> typedKeys)
      throws InvalidKeyException {
    // before anything is copied
    requireCount(typedKeys.size(), signatureSetOf(registry).members().size());
    List<PublicKey> publicKeys = new ArrayList<>(typedKeys.size());
    for (TypedKey typedKey : typedKeys) {
      try {
        publicKeys.add(CryptoProtoCodec.publicKey(typedKey));
      } catch (MalformedCryptoMessageException e) {
        throw new InvalidKeyException("not a typed key", e);
      }
    }
    return of(registry, publicKeys);
  }

  /**
   * The identity of an encoded key set, see {@link #tlv()}, with the rules of {@link #of}.
   *
   * @throws InvalidKeyException if the bytes are not the key set of a direct identity
   */
  public static DirectIdentity fromTlv(SuiteRegistry registry, byte[] tlv)
      throws InvalidKeyException {
    ByteBuffer in = ByteBuffer.wrap(tlv);
    List<PublicKey> publicKeys = new ArrayList<>();
    for (SignatureSet.Member member : signatureSetOf(registry).members()) {
      if (in.remaining() < KeyTlv.ENTRY_HEADER_LENGTH
          || !member.algId().equals(AlgId.readFrom(in))) {
        throw new InvalidKeyException("not the key set of a direct identity");
      }
      int length = in.getShort() & 0xFFFF;
      if (length != member.verifier().publicKeyLength() || length > in.remaining()) {
        throw new InvalidKeyException("wrong length of a key of " + member.algId());
      }
      byte[] key = new byte[length];
      in.get(key);
      publicKeys.add(member.verifier().publicKey(key));
    }
    if (in.hasRemaining()) {
      throw new InvalidKeyException("bytes after the key set of a direct identity");
    }
    return of(registry, publicKeys);
  }

  private static void requireCount(int actual, int expected) throws InvalidKeyException {
    if (actual != expected) {
      throw new InvalidKeyException("a direct identity has " + expected + " key(s), got " + actual);
    }
  }

  /** A copy of the encoded key set. */
  public byte[] tlv() {
    return tlv.clone();
  }

  /** A copy of the 32-byte id of this key set. */
  public byte[] signerId() {
    return signerId.clone();
  }

  /** The keys as the values of a {@code repeated TypedKey} field, ascending. */
  public List<TypedKey> toProto() {
    return keys.values().stream().map(CryptoProtoCodec::toProto).toList();
  }

  /**
   * Whether the block holds exactly one valid signature of every key of this identity, see {@link
   * SignatureSet#verify}.
   *
   * @param context the caller's fixed domain separation
   */
  public boolean verify(byte[] context, byte[] message, SignatureBlock block) {
    return signatureSet.verify(keys, context, message, block);
  }

  @Override
  public boolean equals(Object obj) {
    return obj instanceof DirectIdentity other && Arrays.equals(tlv, other.tlv);
  }

  @Override
  public int hashCode() {
    return Arrays.hashCode(tlv);
  }

  @Override
  public String toString() {
    return "DirectIdentity[" + HexFormat.of().formatHex(signerId) + "]";
  }
}
