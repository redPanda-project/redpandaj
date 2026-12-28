package im.redpanda.crypto.identity;

import com.google.protobuf.ByteString;
import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.SuiteId;
import im.redpanda.crypto.identity.BundleException.Reason;
import im.redpanda.crypto.proto.CryptoProtoCodec;
import im.redpanda.crypto.proto.KeyBundle;
import im.redpanda.crypto.proto.MalformedCryptoMessageException;
import im.redpanda.crypto.proto.TypedKey;
import im.redpanda.crypto.suite.BundleLimits;
import im.redpanda.crypto.suite.OnionSuite;
import im.redpanda.crypto.suite.SuiteRegistry;
import java.security.InvalidKeyException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;

/**
 * The decoded {@code KeyBundle} of SPEC-crypto-agility §3.2 together with its exact bytes, which
 * are what the anchor signs. Immutable.
 *
 * <p><b>Not verified.</b> Decoding checks the form of the bundle and rules (a) and (b) on its
 * anchor. It checks no signature, no proof of work, not whether {@code not_after} has passed and
 * not the policy's rule (c) on {@code sig_keys}.
 */
public final class BundleContent {

  private final byte[] bytes;
  private final IdentityAnchor anchor;
  private final byte[] powNonce;
  private final long seq;
  private final long notAfter;
  private final List<PublicKey> sigKeys;
  private final List<PublicKey> kemKeys;
  private final List<SuiteId> suites;

  private BundleContent(
      byte[] bytes,
      IdentityAnchor anchor,
      KeyBundle message,
      List<PublicKey> sigKeys,
      List<PublicKey> kemKeys,
      List<SuiteId> suites) {
    this.bytes = bytes;
    this.anchor = anchor;
    this.powNonce = message.getPowNonce().toByteArray();
    this.seq = message.getSeq();
    this.notAfter = message.getNotAfter();
    this.sigKeys = List.copyOf(sigKeys);
    this.kemKeys = List.copyOf(kemKeys);
    this.suites = List.copyOf(suites);
  }

  /**
   * Builds the bytes of a bundle; keys may come in any order, suites keep theirs.
   *
   * @throws IllegalArgumentException if a receiver would not decode the result
   */
  public static BundleContent encode(
      SuiteRegistry registry,
      IdentityAnchor anchor,
      byte[] powNonce,
      long seq,
      long notAfter,
      List<PublicKey> sigKeys,
      List<PublicKey> kemKeys,
      List<SuiteId> suites) {
    KeyBundle.Builder message =
        KeyBundle.newBuilder()
            .setIdentityTlv(ByteString.copyFrom(anchor.tlv()))
            .setPowNonce(ByteString.copyFrom(powNonce))
            .setSeq(seq)
            .setNotAfter(notAfter);
    ascending(sigKeys).forEach(key -> message.addSigKeys(CryptoProtoCodec.toProto(key)));
    ascending(kemKeys).forEach(key -> message.addKemKeys(CryptoProtoCodec.toProto(key)));
    suites.forEach(suite -> message.addSuites(CryptoProtoCodec.wireValue(suite)));
    BundleContent content;
    try {
      content = decode(registry, message.build().toByteArray());
    } catch (BundleException e) {
      throw new IllegalArgumentException(e.getMessage(), e);
    }
    // a receiver skips them, a sender must not publish what it cannot name itself
    if (content.kemKeys.size() != kemKeys.size()) {
      throw new IllegalArgumentException("kem key of an unknown algorithm");
    }
    return content;
  }

  private static List<PublicKey> ascending(List<PublicKey> keys) {
    List<PublicKey> sorted = new ArrayList<>(keys);
    sorted.sort(Comparator.comparingInt(key -> CryptoProtoCodec.wireValue(key.algId())));
    return sorted;
  }

  /** Reads the {@code bundle} bytes from the other side, cheap checks first. */
  public static BundleContent decode(SuiteRegistry registry, byte[] bytes) throws BundleException {
    BundleLimits limits = registry.bundleLimits();
    if (bytes.length > limits.maxSignedBundleBytes()) {
      throw new BundleException(Reason.TOO_LARGE);
    }
    byte[] copy = bytes.clone();
    try {
      KeyBundle message = CryptoProtoCodec.parseKeyBundle(copy);
      IdentityAnchor anchor =
          IdentityAnchor.decode(registry, message.getIdentityTlv().toByteArray());
      if (message.getPowNonce().size() != limits.powNonceLength()) {
        throw new BundleException(Reason.POW_NONCE);
      }
      // uint64 on the wire: values from 2^63 are negative here
      if (message.getSeq() <= 0) {
        throw new BundleException(Reason.SEQ);
      }
      if (message.getNotAfter() <= 0) {
        throw new BundleException(Reason.NOT_AFTER);
      }
      return new BundleContent(
          copy,
          anchor,
          message,
          sigKeys(registry, message.getSigKeysList()),
          kemKeys(registry, message.getKemKeysList()),
          suites(limits, message.getSuitesList()));
    } catch (MalformedCryptoMessageException e) {
      throw new BundleException(Reason.MALFORMED, e);
    }
  }

  private static List<PublicKey> sigKeys(SuiteRegistry registry, List<TypedKey> entries)
      throws BundleException, MalformedCryptoMessageException {
    if (entries.isEmpty() || entries.size() > registry.bundleLimits().maxSigKeys()) {
      throw new BundleException(Reason.SIG_KEY_COUNT);
    }
    List<PublicKey> keys = new ArrayList<>();
    int previous = -1;
    for (TypedKey entry : entries) {
      AlgId algId = CryptoProtoCodec.algId(entry.getAlgId());
      if (entry.getAlgId() <= previous) {
        throw new BundleException(Reason.SIG_KEY_ORDER);
      }
      previous = entry.getAlgId();
      var verifier =
          registry
              .verifier(algId)
              .orElseThrow(() -> new BundleException(Reason.SIG_KEY_UNKNOWN_ALGORITHM));
      if (entry.getKey().size() != verifier.publicKeyLength()) {
        throw new BundleException(Reason.SIG_KEY);
      }
      try {
        keys.add(verifier.publicKey(entry.getKey().toByteArray()));
      } catch (InvalidKeyException e) {
        throw new BundleException(Reason.SIG_KEY, e);
      }
    }
    return keys;
  }

  /** Keys of algorithms this build does not know are skipped: a later build may add one. */
  private static List<PublicKey> kemKeys(SuiteRegistry registry, List<TypedKey> entries)
      throws BundleException, MalformedCryptoMessageException {
    if (entries.size() > registry.bundleLimits().maxKemKeys()) {
      throw new BundleException(Reason.KEM_KEY_COUNT);
    }
    List<PublicKey> keys = new ArrayList<>();
    int previous = -1;
    for (TypedKey entry : entries) {
      AlgId algId = CryptoProtoCodec.algId(entry.getAlgId());
      if (entry.getAlgId() <= previous) {
        throw new BundleException(Reason.KEM_KEY_ORDER);
      }
      previous = entry.getAlgId();
      if (entry.getKey().isEmpty()) {
        throw new BundleException(Reason.KEM_KEY);
      }
      var port = registry.onionKeyAgreement(algId);
      if (port.isEmpty()) {
        continue;
      }
      if (entry.getKey().size() != port.get().publicKeyLength()) {
        throw new BundleException(Reason.KEM_KEY);
      }
      try {
        keys.add(port.get().publicKey(entry.getKey().toByteArray()));
      } catch (InvalidKeyException e) {
        throw new BundleException(Reason.KEM_KEY, e);
      }
    }
    return keys;
  }

  private static List<SuiteId> suites(BundleLimits limits, List<Integer> entries)
      throws BundleException, MalformedCryptoMessageException {
    if (entries.size() > limits.maxSuites()) {
      throw new BundleException(Reason.SUITE_COUNT);
    }
    List<SuiteId> suites = new ArrayList<>();
    for (int entry : entries) {
      SuiteId suite = CryptoProtoCodec.suiteId(entry);
      if (suites.contains(suite)) {
        throw new BundleException(Reason.SUITE_DUPLICATE);
      }
      suites.add(suite);
    }
    return suites;
  }

  /** A copy of the exact {@code bundle} bytes: what the anchor signs. */
  public byte[] bytes() {
    return bytes.clone();
  }

  public IdentityAnchor anchor() {
    return anchor;
  }

  /** A copy. */
  public byte[] powNonce() {
    return powNonce.clone();
  }

  /** At least 1. */
  public long seq() {
    return seq;
  }

  /** Unix seconds, at least 1. */
  public long notAfter() {
    return notAfter;
  }

  /** The operational signature keys, one per algorithm, ascending. */
  public List<PublicKey> sigKeys() {
    return sigKeys;
  }

  /** The static key-agreement keys of algorithms this build knows, ascending. */
  public List<PublicKey> kemKeys() {
    return kemKeys;
  }

  /**
   * The key to seal an onion layer of this suite to: empty unless the bundle announces the suite
   * and holds a key of its key agreement.
   */
  public Optional<PublicKey> hopKey(OnionSuite suite) {
    if (!suites.contains(suite.id())) {
      return Optional.empty();
    }
    AlgId algId = suite.keyAgreement().algId();
    return kemKeys.stream().filter(key -> key.algId().equals(algId)).findFirst();
  }

  /** ONION suites in preference order; may name suites this build does not ship. */
  public List<SuiteId> suites() {
    return suites;
  }
}
