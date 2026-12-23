package im.redpanda.crypto.identity;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.DiffieHellman;
import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.Layer;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.SuiteId;
import im.redpanda.crypto.suite.BundleLimits;
import im.redpanda.crypto.suite.Protocol24Suites;
import im.redpanda.crypto.suite.SignatureSet;
import im.redpanda.crypto.suite.SuiteRegistry;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.InvalidKeyException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * The node's own identity anchor and key bundle (SPEC-crypto-agility §3.1, §3.2).
 *
 * <p>{@link #refresh()} creates what is missing and renews the bundle when it is due. It stores in
 * an order that survives a crash at any point: new keys before anything is signed with them, a new
 * {@code seq} before it is signed, the signed bundle before {@link #current()} hands it out. So no
 * {@code seq} is signed twice and nothing is published that is not stored. The one exception: after
 * an older copy of the state was restored while the clock is behind the lost {@code seq}, that
 * number can be assigned again.
 */
public final class OwnIdentity {

  private static final byte[] SIGNATURE_CONTEXT =
      SignedBundle.SIGNATURE_CONTEXT.getBytes(StandardCharsets.US_ASCII);

  private final SuiteRegistry registry;
  private final SignatureSet anchorSet;
  private final SignatureSet operationalSet;
  private final UnixClock clock;
  private final IdentityStore store;

  /** Serialises {@link #refresh()}. */
  private final Object refreshLock = new Object();

  /** What the store holds as far as this instance knows; guarded by {@link #refreshLock}. */
  private IdentityState state;

  /**
   * The keys of {@link #state} once it is complete, checked and stored, so that they are derived
   * once only; guarded by {@link #refreshLock}.
   */
  private Keys keys;

  /** The published bundle with the keys that sign for it, replaced as a whole. */
  private volatile IdentitySpeaker published;

  /** The identity of a node with the algorithms of this build. */
  public static OwnIdentity forNode(UnixClock clock, IdentityStore store) {
    return new OwnIdentity(
        Protocol24Suites.registry(),
        Protocol24Suites.nodeAnchorSet(),
        Protocol24Suites.nodeOperationalSet(),
        clock,
        store);
  }

  OwnIdentity(
      SuiteRegistry registry,
      SignatureSet anchorSet,
      SignatureSet operationalSet,
      UnixClock clock,
      IdentityStore store) {
    this.registry = registry;
    this.anchorSet = anchorSet;
    this.operationalSet = operationalSet;
    this.clock = clock;
    this.store = store;
  }

  /**
   * The stored and verified bundle, unless a receiver would reject it for its {@code not_after} at
   * the present time: expired, or too far ahead because the clock was set back. Never blocks.
   */
  public Optional<VerifiedBundle> current() {
    return speaker().map(IdentitySpeaker::bundle);
  }

  /**
   * The {@link #current()} bundle together with the operational keys that belong to it. Never
   * blocks, also not while {@link #refresh()} runs; empty while there is no such bundle.
   */
  public Optional<IdentitySpeaker> speaker() {
    IdentitySpeaker speaker = published;
    if (speaker == null || !isAcceptedAt(speaker.bundle().content(), clock.unixSeconds())) {
      return Optional.empty();
    }
    return Optional.of(speaker);
  }

  private void publish(VerifiedBundle bundle) {
    published = new IdentitySpeaker(bundle, operationalSet, keys.sigPrivateKeys());
  }

  private boolean isAcceptedAt(BundleContent content, long now) {
    BundleLimits limits = registry.bundleLimits();
    long remaining = content.notAfter() - now;
    return remaining > 0
        && remaining <= limits.maxLifetimeSeconds() + limits.notAfterToleranceSeconds();
  }

  /**
   * Makes sure there is a stored bundle that is not due for renewal. Blocks while it signs; never
   * call it on the selector thread.
   *
   * @return fingerprint and {@code seq} of a newly signed bundle, or empty if nothing was due
   * @throws StoreException if the stored state cannot be read, used or written
   * @throws GeneralSecurityException if signing fails
   */
  public Optional<String> refresh() throws GeneralSecurityException {
    synchronized (refreshLock) {
      return refreshLocked();
    }
  }

  private Optional<String> refreshLocked() throws GeneralSecurityException {
    if (keys == null) {
      load();
    }

    IdentitySpeaker speaking = published;
    VerifiedBundle stored = speaking == null ? null : speaking.bundle();
    if (stored == null) {
      stored = verified(state.signedBundle()).filter(b -> matches(b.content(), keys)).orElse(null);
      if (stored != null) {
        publish(stored);
      }
    }
    long now = clock.unixSeconds();
    if (stored != null && !isDue(stored.content(), keys, now)) {
      return Optional.empty();
    }

    long highest = state.seq();
    if (stored != null && stored.content().seq() > highest) {
      highest = stored.content().seq();
    }
    long seq = nextSeq(highest, now);
    IdentityState reserved = state.withSeq(seq);
    store.save(reserved);
    state = reserved;

    byte[] signed = sign(keys, seq, now + registry.bundleLimits().maxLifetimeSeconds());
    VerifiedBundle next = verifier().verify(signed);
    IdentityState complete = state.withSignedBundle(signed);
    store.save(complete);
    state = complete;
    publish(next);
    return Optional.of("fingerprint " + next.fingerprint() + ", seq " + seq);
  }

  /**
   * Loads the state, creates what it lacks and derives its keys. Nothing is kept unless all of that
   * works, so the next attempt reads the store again.
   */
  private void load() throws GeneralSecurityException {
    IdentityState stored = store.load().orElse(null);
    IdentityState complete = complete(stored);
    // checks everything that is kept, so a damaged state is never written back
    Keys checked = keys(complete);
    if (complete != stored) {
      store.save(complete);
    }
    state = complete;
    keys = checked;
  }

  /**
   * Higher than every {@code seq} assigned before and, unless the clock is behind, than any that a
   * restored older copy of the state has forgotten.
   */
  static long nextSeq(long highest, long nowSeconds) {
    if (highest == Long.MAX_VALUE) {
      throw new IllegalStateException("key bundle seq is exhausted");
    }
    return highest + 1 > nowSeconds ? highest + 1 : nowSeconds;
  }

  /** The keys of a state in use: the anchor and, of the others, those the bundle carries. */
  private record Keys(
      IdentityAnchor anchor,
      Map<AlgId, PrivateKey> anchorKeys,
      byte[] powNonce,
      List<PublicKey> sigKeys,
      Map<AlgId, PrivateKey> sigPrivateKeys,
      List<PublicKey> kemKeys,
      List<SuiteId> suites) {}

  /**
   * The state with every key this build needs; keys that are there stay. The same instance if
   * nothing was missing.
   */
  private IdentityState complete(IdentityState stored) throws StoreException {
    List<byte[]> anchorKeys = new ArrayList<>();
    List<byte[]> sigKeys = new ArrayList<>();
    List<byte[]> kemKeys = new ArrayList<>();
    byte[] nonce;
    boolean added = stored == null;
    if (stored == null) {
      for (SignatureSet.Member member : anchorSet.members()) {
        anchorKeys.add(encode(member.signer().generateKeyPair(), member.signer().seedLength()));
      }
      nonce = ProofOfWork.search(registry, anchorOf(anchorKeys).fingerprint());
    } else {
      anchorKeys.addAll(stored.anchorKeys());
      sigKeys.addAll(stored.sigKeys());
      kemKeys.addAll(stored.kemKeys());
      nonce = stored.powNonce();
    }
    for (SignatureSet.Member member : operationalSet.members()) {
      if (find(sigKeys, member.algId()) == null) {
        sigKeys.add(encode(member.signer().generateKeyPair(), member.signer().seedLength()));
        added = true;
      }
    }
    for (DiffieHellman port : kemPorts()) {
      if (find(kemKeys, port.algId()) == null) {
        kemKeys.add(encode(port.generateKeyPair(), port.seedLength()));
        added = true;
      }
    }
    if (!added) {
      return stored;
    }
    return new IdentityState(
        anchorKeys,
        nonce,
        stored == null ? 0 : stored.seq(),
        sigKeys,
        kemKeys,
        stored == null ? null : stored.signedBundle());
  }

  private Keys keys(IdentityState from) throws StoreException {
    Map<AlgId, PrivateKey> anchorKeys = new LinkedHashMap<>();
    IdentityAnchor anchor = anchorOf(from.anchorKeys());
    for (SignatureSet.Member member : anchorSet.members()) {
      anchorKeys.put(member.algId(), privateKey(find(from.anchorKeys(), member.algId())));
    }
    if (from.seq() < 0 || !ProofOfWork.satisfies(registry, anchor.fingerprint(), from.powNonce())) {
      throw new StoreException("the stored identity has no valid seq or proof of work");
    }
    List<PublicKey> sigKeys = new ArrayList<>();
    Map<AlgId, PrivateKey> sigPrivateKeys = new LinkedHashMap<>();
    for (SignatureSet.Member member : operationalSet.members()) {
      byte[] key = find(from.sigKeys(), member.algId());
      sigKeys.add(
          publicKey(key, member.signer().seedLength(), member.signer()::keyPairFromPrivate));
      sigPrivateKeys.put(member.algId(), privateKey(key));
    }
    List<PublicKey> kemKeys = new ArrayList<>();
    for (DiffieHellman port : kemPorts()) {
      byte[] key = find(from.kemKeys(), port.algId());
      kemKeys.add(publicKey(key, port.seedLength(), port::keyPairFromPrivate));
    }
    return new Keys(
        anchor,
        anchorKeys,
        from.powNonce(),
        sigKeys,
        sigPrivateKeys,
        kemKeys,
        registry.shipped(Layer.ONION));
  }

  private IdentityAnchor anchorOf(List<byte[]> anchorKeys) throws StoreException {
    if (anchorKeys.size() != anchorSet.members().size()) {
      throw new StoreException("the stored anchor does not have the keys of the anchor set");
    }
    List<PublicKey> publicKeys = new ArrayList<>();
    for (SignatureSet.Member member : anchorSet.members()) {
      byte[] key = find(anchorKeys, member.algId());
      publicKeys.add(
          publicKey(key, member.signer().seedLength(), member.signer()::keyPairFromPrivate));
    }
    return IdentityAnchor.of(registry, publicKeys);
  }

  /** The key agreements of the shipped ONION suites, one per algorithm. */
  private List<DiffieHellman> kemPorts() {
    Map<AlgId, DiffieHellman> ports = new LinkedHashMap<>();
    for (SuiteId suite : registry.shipped(Layer.ONION)) {
      DiffieHellman port = registry.onion(suite).orElseThrow().keyAgreement();
      ports.putIfAbsent(port.algId(), port);
    }
    return List.copyOf(ports.values());
  }

  /** {@code u16(alg_id) || seed}. */
  private static byte[] encode(KeyPair pair, int seedLength) {
    PrivateKey key = pair.privateKey();
    if (key.length() != seedLength) {
      throw new IllegalStateException("the private key of " + key.algId() + " is not its seed");
    }
    ByteBuffer buffer = ByteBuffer.allocate(AlgId.ENCODED_LENGTH + seedLength);
    key.algId().writeTo(buffer);
    return buffer.put(key.bytes()).array();
  }

  /** The stored key of this algorithm, or null. */
  private static byte[] find(List<byte[]> keys, AlgId algId) throws StoreException {
    for (byte[] key : keys) {
      if (key.length <= AlgId.ENCODED_LENGTH) {
        throw new StoreException("a stored key is too short");
      }
      if (AlgId.readFrom(ByteBuffer.wrap(key)).equals(algId)) {
        return key;
      }
    }
    return null;
  }

  private static PrivateKey privateKey(byte[] stored) {
    ByteBuffer buffer = ByteBuffer.wrap(stored);
    AlgId algId = AlgId.readFrom(buffer);
    byte[] seed = new byte[buffer.remaining()];
    buffer.get(seed);
    return new PrivateKey(algId, seed);
  }

  /** Port method that rebuilds a key pair from its stored private key. */
  private interface Rebuild {
    KeyPair from(byte[] privateKey) throws InvalidKeyException;
  }

  private static PublicKey publicKey(byte[] stored, int seedLength, Rebuild port)
      throws StoreException {
    if (stored == null || stored.length != AlgId.ENCODED_LENGTH + seedLength) {
      throw new StoreException("a stored key is missing or has the wrong length");
    }
    try {
      return port.from(privateKey(stored).bytes()).publicKey();
    } catch (InvalidKeyException e) {
      throw new StoreException("a stored key is not a private key of its algorithm", e);
    }
  }

  /** The node applies no policy to itself; its sig_keys are what this build ships. */
  private BundleVerifier verifier() {
    return new BundleVerifier(registry, clock, algIds -> true);
  }

  private Optional<VerifiedBundle> verified(byte[] signedBundle) {
    if (signedBundle == null) {
      return Optional.empty();
    }
    try {
      return Optional.of(verifier().verify(signedBundle));
    } catch (BundleException e) {
      return Optional.empty();
    }
  }

  private static boolean matches(BundleContent content, Keys keys) {
    return content.anchor().fingerprint().equals(keys.anchor().fingerprint())
        && content.sigKeys().equals(keys.sigKeys())
        && content.kemKeys().equals(keys.kemKeys())
        && content.suites().equals(keys.suites());
  }

  private boolean isDue(BundleContent content, Keys keys, long now) {
    BundleLimits limits = registry.bundleLimits();
    return !isAcceptedAt(content, now)
        || content.notAfter() - now <= limits.maxLifetimeSeconds() - limits.renewAfterSeconds()
        || !matches(content, keys);
  }

  private byte[] sign(Keys keys, long seq, long notAfter) throws InvalidKeyException {
    byte[] bundle =
        BundleContent.encode(
                registry,
                keys.anchor(),
                keys.powNonce(),
                seq,
                notAfter,
                keys.sigKeys(),
                keys.kemKeys(),
                keys.suites())
            .bytes();
    return SignedBundle.encode(
        registry, bundle, anchorSet.sign(keys.anchorKeys(), SIGNATURE_CONTEXT, bundle));
  }
}
