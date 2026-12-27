package im.redpanda.crypto.identity;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.Digest;
import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.Verifier;
import im.redpanda.crypto.identity.BundleException.Reason;
import im.redpanda.crypto.proto.CryptoProtoCodec;
import im.redpanda.crypto.suite.SignatureSet;
import im.redpanda.crypto.suite.SuiteRegistry;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.InvalidKeyException;
import java.util.ArrayList;
import java.util.List;

/**
 * The immutable keys of an identity (SPEC-crypto-agility §3.1):
 *
 * <pre>
 * identity_tlv = for each anchor key, ascending AlgId: u16(alg_id) || u16(len) || key
 * fingerprint  = SHA-256("rp-identity-v1" || identity_tlv)
 * </pre>
 *
 * <p>An instance always satisfies rules (a) and (b): one key per algorithm, ascending, and the
 * algorithms of one anchor set of the registry.
 */
public final class IdentityAnchor {

  private static final byte[] FINGERPRINT_PREFIX =
      "rp-identity-v1".getBytes(StandardCharsets.US_ASCII);

  private static final int ENTRY_HEADER_LENGTH = AlgId.ENCODED_LENGTH + Short.BYTES;

  private final byte[] tlv;
  private final List<PublicKey> keys;
  private final SignatureSet signatureSet;
  private final Fingerprint fingerprint;

  private IdentityAnchor(
      byte[] tlv, List<PublicKey> keys, SignatureSet signatureSet, Fingerprint fingerprint) {
    this.tlv = tlv;
    this.keys = List.copyOf(keys);
    this.signatureSet = signatureSet;
    this.fingerprint = fingerprint;
  }

  /**
   * The anchor of these keys, in any order.
   *
   * @throws IllegalArgumentException if they do not form an anchor the registry accepts
   */
  public static IdentityAnchor of(SuiteRegistry registry, List<PublicKey> keys) {
    List<PublicKey> sorted = new ArrayList<>(keys);
    sorted.sort((a, b) -> order(a.algId()) - order(b.algId()));
    int length = 0;
    for (PublicKey key : sorted) {
      length += ENTRY_HEADER_LENGTH + key.length();
    }
    ByteBuffer buffer = ByteBuffer.allocate(length);
    for (PublicKey key : sorted) {
      key.algId().writeTo(buffer);
      buffer.putShort((short) key.length()).put(key.bytes());
    }
    try {
      return decode(registry, buffer.array());
    } catch (BundleException e) {
      throw new IllegalArgumentException(e.getMessage(), e);
    }
  }

  /** Reads an {@code identity_tlv} from the other side and applies rules (a) and (b). */
  public static IdentityAnchor decode(SuiteRegistry registry, byte[] tlv) throws BundleException {
    if (tlv.length > registry.bundleLimits().maxSignedBundleBytes()) {
      throw new BundleException(Reason.TOO_LARGE);
    }
    byte[] copy = tlv.clone();
    ByteBuffer buffer = ByteBuffer.wrap(copy);
    List<AlgId> algIds = new ArrayList<>();
    List<Verifier> verifiers = new ArrayList<>();
    List<byte[]> encodedKeys = new ArrayList<>();
    int previous = -1;
    while (buffer.hasRemaining()) {
      if (buffer.remaining() < ENTRY_HEADER_LENGTH) {
        throw new BundleException(Reason.ANCHOR_MALFORMED);
      }
      AlgId algId = AlgId.readFrom(buffer);
      int keyLength = buffer.getShort() & 0xFFFF;
      if (keyLength > buffer.remaining()) {
        throw new BundleException(Reason.ANCHOR_MALFORMED);
      }
      if (order(algId) <= previous) {
        throw new BundleException(Reason.ANCHOR_ORDER);
      }
      previous = order(algId);
      verifiers.add(
          registry
              .verifier(algId)
              .orElseThrow(() -> new BundleException(Reason.ANCHOR_UNKNOWN_ALGORITHM)));
      algIds.add(algId);
      byte[] key = new byte[keyLength];
      buffer.get(key);
      encodedKeys.add(key);
    }
    SignatureSet set =
        registry.anchorSetOf(algIds).orElseThrow(() -> new BundleException(Reason.ANCHOR_SET));
    List<PublicKey> keys = new ArrayList<>();
    for (int i = 0; i < verifiers.size(); i++) {
      keys.add(publicKey(verifiers.get(i), encodedKeys.get(i)));
    }
    return new IdentityAnchor(copy, keys, set, fingerprintOf(registry, copy));
  }

  private static PublicKey publicKey(Verifier verifier, byte[] encoded) throws BundleException {
    if (encoded.length != verifier.publicKeyLength()) {
      throw new BundleException(Reason.ANCHOR_KEY);
    }
    try {
      return verifier.publicKey(encoded);
    } catch (InvalidKeyException e) {
      throw new BundleException(Reason.ANCHOR_KEY, e);
    }
  }

  private static Fingerprint fingerprintOf(SuiteRegistry registry, byte[] tlv) {
    Digest digest = registry.fixedPurposeDigest("fingerprint").orElseThrow();
    ByteBuffer input = ByteBuffer.allocate(FINGERPRINT_PREFIX.length + tlv.length);
    input.put(FINGERPRINT_PREFIX).put(tlv);
    return new Fingerprint(digest.hash(input.array()));
  }

  /** The u16 value of an id: the order of the entries. */
  private static int order(AlgId algId) {
    return CryptoProtoCodec.wireValue(algId);
  }

  /** A copy of the exact {@code identity_tlv} bytes. */
  public byte[] tlv() {
    return tlv.clone();
  }

  /** One key per algorithm, ascending. */
  public List<PublicKey> keys() {
    return keys;
  }

  /** The anchor set these keys form: what signs and verifies a bundle of this identity. */
  public SignatureSet signatureSet() {
    return signatureSet;
  }

  public Fingerprint fingerprint() {
    return fingerprint;
  }
}
