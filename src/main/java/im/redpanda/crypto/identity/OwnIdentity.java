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
 *
 * <p>With an {@link OwnBundlePolicy} the bundle follows the policy (§6.2): it is signed with the
 * registered signature set of most algorithms that the policy accepts and names the ONION suites
 * the policy accepts. Missing keys are created, none is deleted. Every policy applied while this
 * instance lives gets a bundle with a higher {@code seq}; at the start the stored bundle stays
 * unless its content differs from what the policy demands.
 */
public final class OwnIdentity {

  private static final byte[] SIGNATURE_CONTEXT =
      SignedBundle.SIGNATURE_CONTEXT.getBytes(StandardCharsets.US_ASCII);

  private final SuiteRegistry registry;
  private final SignatureSet anchorSet;

  /** The set without a policy, and if a policy accepts none and there is no bundle yet. */
  private final SignatureSet defaultSet;

  private final UnixClock clock;
  private final IdentityStore store;

  /** Null without a crypto policy. */
  private final OwnBundlePolicy policy;

  /** Serialises {@link #refresh()}. */
  private final Object refreshLock = new Object();

  /** What the store holds as far as this instance knows; guarded by {@link #refreshLock}. */
  private IdentityState state;

  /**
   * The keys of {@link #state} for the signature set in use, once it is complete, checked and
   * stored, so that they are derived once only; guarded by {@link #refreshLock}.
   */
  private Keys keys;

  /** The applied policy the bundle follows; guarded by {@link #refreshLock}. */
  private Object followedPolicy;

  /** The last policy a successful {@link #refresh()} has seen the bundle to fit. */
  private volatile Followed followed;

  private volatile long epochWithoutSignatureSet = -1;

  private record Followed(Object policy, long epoch) {}

  /** The published bundle with the keys that sign for it, replaced as a whole. */
  private volatile IdentitySpeaker published;

  /**
   * The identity of a node with the algorithms of this build. The policy in effect now is the one
   * the stored bundle is compared with; any later one gets a new bundle.
   *
   * @param policy the policy to follow, or null
   */
  public static OwnIdentity forNode(UnixClock clock, IdentityStore store, OwnBundlePolicy policy) {
    return new OwnIdentity(
        Protocol24Suites.registry(),
        Protocol24Suites.nodeAnchorSet(),
        Protocol24Suites.nodeOperationalSet(),
        clock,
        store,
        policy);
  }

  OwnIdentity(
      SuiteRegistry registry,
      SignatureSet anchorSet,
      SignatureSet defaultSet,
      UnixClock clock,
      IdentityStore store) {
    this(registry, anchorSet, defaultSet, clock, store, null);
  }

  OwnIdentity(
      SuiteRegistry registry,
      SignatureSet anchorSet,
      SignatureSet defaultSet,
      UnixClock clock,
      IdentityStore store,
      OwnBundlePolicy policy) {
    this.registry = registry;
    this.anchorSet = anchorSet;
    this.defaultSet = defaultSet;
    this.clock = clock;
    this.store = store;
    this.policy = policy;
    this.followedPolicy = policy == null ? null : policy.current().policy();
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

  /**
   * Whether the published bundle was made for the policy of this epoch or a later one. Never
   * blocks. Without a crypto policy: false.
   */
  public boolean isPublishedFor(long epoch) {
    Followed seen = followed;
    return seen != null && seen.epoch() >= epoch && speaker().isPresent();
  }

  /**
   * Whether the published bundle was made for the policy in effect now. Never blocks. Without a
   * crypto policy: whether there is a bundle.
   */
  public boolean isPublishedForCurrentPolicy() {
    if (policy == null) {
      return speaker().isPresent();
    }
    Followed seen = followed;
    return seen != null && seen.policy() == policy.current().policy() && speaker().isPresent();
  }

  /**
   * The epoch of the policy that, at the last {@link #refresh()}, accepted no registered signature
   * set, so that the bundle keeps the one it has; -1 if it accepted one.
   */
  public long epochWithoutSignatureSet() {
    return epochWithoutSignatureSet;
  }

  private void publish(VerifiedBundle bundle, Keys signing) {
    published = new IdentitySpeaker(bundle, signing.set(), signing.sigPrivateKeys());
  }

  private boolean isAcceptedAt(BundleContent content, long now) {
    BundleLimits limits = registry.bundleLimits();
    long remaining = content.notAfter() - now;
    return remaining > 0
        && remaining <= limits.maxLifetimeSeconds() + limits.notAfterToleranceSeconds();
  }

  /**
   * Makes sure there is a stored bundle that is not due for renewal and fits the policy. Blocks
   * while it signs; never call it on the selector thread.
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
    OwnBundlePolicy.Demand demand = policy == null ? null : policy.current();
    IdentityState read = state != null ? state : store.load().orElse(null);
    if (published == null && read != null) {
      // before any key is created, so that a failing write does not leave the node without it
      publishStored(read);
    }
    BundleContent present = present(read);
    SignatureSet set = signatureSet(demand, present);
    if (keys == null || !keys.set().equals(set)) {
      take(read, set);
    }
    List<SuiteId> suites = suites(demand, present);

    IdentitySpeaker speaking = published;
    VerifiedBundle stored = speaking == null ? null : speaking.bundle();
    long now = clock.unixSeconds();
    boolean newPolicy = demand != null && demand.policy() != followedPolicy;
    if (!newPolicy && stored != null && !isDue(stored.content(), keys, suites, now)) {
      follow(demand);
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

    byte[] signed = sign(keys, suites, seq, now + registry.bundleLimits().maxLifetimeSeconds());
    VerifiedBundle next = verifier().verify(signed);
    IdentityState complete = state.withSignedBundle(signed);
    store.save(complete);
    state = complete;
    publish(next, keys);
    follow(demand);
    return Optional.of("fingerprint " + next.fingerprint() + ", seq " + seq);
  }

  private void follow(OwnBundlePolicy.Demand demand) {
    if (demand != null) {
      followedPolicy = demand.policy();
      followed = new Followed(demand.policy(), demand.epoch());
    }
  }

  /**
   * Takes over a state for a signature set: creates what it lacks and derives its keys. Nothing is
   * kept unless all of that works, so the next attempt tries again.
   */
  private void take(IdentityState read, SignatureSet set) throws GeneralSecurityException {
    IdentityState complete = complete(read, set);
    // checks everything that is used, so a damaged state is never written back
    Keys checked = keys(complete, set);
    if (complete != read) {
      store.save(complete);
    }
    state = complete;
    keys = checked;
  }

  /** What the bundle in use says, or the stored one; null if there is none that can be read. */
  private BundleContent present(IdentityState read) {
    IdentitySpeaker speaking = published;
    if (speaking != null) {
      return speaking.bundle().content();
    }
    if (read == null || read.signedBundle() == null) {
      return null;
    }
    try {
      return BundleContent.decode(
          registry, SignedBundle.decode(registry, read.signedBundle()).bundle());
    } catch (BundleException e) {
      return null;
    }
  }

  /**
   * Without a policy the default set. Otherwise the registered set with the most algorithms that
   * the policy accepts, of equal ones the first; if it accepts none, the set of the present bundle.
   */
  private SignatureSet signatureSet(OwnBundlePolicy.Demand demand, BundleContent present) {
    if (demand == null) {
      return defaultSet;
    }
    Optional<SignatureSet> accepted =
        registry.signatureSetsInOrder().stream()
            .filter(set -> demand.sigSets().acceptsSigSet(set.algIds()))
            .reduce((best, set) -> set.members().size() > best.members().size() ? set : best);
    epochWithoutSignatureSet = accepted.isPresent() ? -1 : demand.epoch();
    return accepted
        .or(() -> Optional.ofNullable(present).flatMap(content -> setOf(content.sigKeys())))
        .orElse(defaultSet);
  }

  private Optional<SignatureSet> setOf(List<PublicKey> sigKeys) {
    return registry.signatureSetOf(sigKeys.stream().map(PublicKey::algId).toList());
  }

  /**
   * The ONION suites of the bundle: those the policy accepts. If it accepts none, or without a
   * policy, those of the present bundle resp. all that are shipped.
   */
  private List<SuiteId> suites(OwnBundlePolicy.Demand demand, BundleContent present) {
    if (demand != null) {
      if (!demand.onionSuites().isEmpty()) {
        return demand.onionSuites();
      }
      if (present != null) {
        return present.suites();
      }
    }
    return registry.shipped(Layer.ONION);
  }

  /**
   * Publishes the stored bundle if it verifies and is made of keys of this state, also if it is not
   * what would be signed now.
   */
  private void publishStored(IdentityState from) throws StoreException {
    VerifiedBundle bundle = verified(from.signedBundle()).orElse(null);
    if (bundle == null) {
      return;
    }
    BundleContent content = bundle.content();
    Optional<SignatureSet> set = setOf(content.sigKeys());
    if (set.isEmpty()) {
      return;
    }
    for (SignatureSet.Member member : set.get().members()) {
      if (find(from.sigKeys(), member.algId()) == null) {
        return;
      }
    }
    for (DiffieHellman port : kemPorts()) {
      // such a bundle lacks a key of this build and is replaced
      if (find(from.kemKeys(), port.algId()) == null) {
        return;
      }
    }
    Keys own = keys(from, set.get());
    if (!content.anchor().fingerprint().equals(own.anchor().fingerprint())
        || !content.sigKeys().equals(own.sigKeys())
        || !content.kemKeys().equals(own.kemKeys())) {
      return;
    }
    publish(bundle, own);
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

  /** The keys of a state in use: the anchor and, of the others, those a bundle of a set carries. */
  private record Keys(
      SignatureSet set,
      IdentityAnchor anchor,
      Map<AlgId, PrivateKey> anchorKeys,
      byte[] powNonce,
      List<PublicKey> sigKeys,
      Map<AlgId, PrivateKey> sigPrivateKeys,
      List<PublicKey> kemKeys) {}

  /**
   * The state with every key this build needs; keys that are there stay. The same instance if
   * nothing was missing.
   */
  private IdentityState complete(IdentityState stored, SignatureSet set) throws StoreException {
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
    for (SignatureSet.Member member : set.members()) {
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

  private Keys keys(IdentityState from, SignatureSet set) throws StoreException {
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
    for (SignatureSet.Member member : set.members()) {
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
    return new Keys(set, anchor, anchorKeys, from.powNonce(), sigKeys, sigPrivateKeys, kemKeys);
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

  private static boolean matches(BundleContent content, Keys keys, List<SuiteId> suites) {
    return content.anchor().fingerprint().equals(keys.anchor().fingerprint())
        && content.sigKeys().equals(keys.sigKeys())
        && content.kemKeys().equals(keys.kemKeys())
        && content.suites().equals(suites);
  }

  private boolean isDue(BundleContent content, Keys keys, List<SuiteId> suites, long now) {
    BundleLimits limits = registry.bundleLimits();
    return !isAcceptedAt(content, now)
        || content.notAfter() - now <= limits.maxLifetimeSeconds() - limits.renewAfterSeconds()
        || !matches(content, keys, suites);
  }

  private byte[] sign(Keys keys, List<SuiteId> suites, long seq, long notAfter)
      throws InvalidKeyException {
    byte[] bundle =
        BundleContent.encode(
                registry,
                keys.anchor(),
                keys.powNonce(),
                seq,
                notAfter,
                keys.sigKeys(),
                keys.kemKeys(),
                suites)
            .bytes();
    return SignedBundle.encode(
        registry, bundle, anchorSet.sign(keys.anchorKeys(), SIGNATURE_CONTEXT, bundle));
  }
}
