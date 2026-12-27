package im.redpanda.crypto.identity;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.Digest;
import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.SignatureBlock;
import im.redpanda.crypto.identity.BundleException.Reason;
import im.redpanda.crypto.suite.BundleLimits;
import im.redpanda.crypto.suite.SignatureSet;
import im.redpanda.crypto.suite.SuiteRegistry;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;

/**
 * Verifies the key bundles of other identities and keeps the verified ones in memory
 * (SPEC-crypto-agility §3.2), cheapest check first (rule (d)). Three bounded stores, sized by the
 * registry's {@link BundleLimits}:
 *
 * <ul>
 *   <li>the cache of verified bundles, least recently used first out;
 *   <li>per fingerprint the highest {@code seq} and the hash of its signed {@code bundle} field,
 *       kept until the latest {@code not_after} accepted from it, also after the bytes were evicted
 *       (a tombstone);
 *   <li>the negative cache: hashes of {@code SignedKeyBundle} bytes with a bad anchor signature.
 * </ul>
 *
 * <p>Thread safe. Signatures are verified outside the monitor. {@link #verify} and {@link #restore}
 * block for as long as that takes: never call them on the selector thread.
 *
 * <p>The work is not limited here: threads that deliver the same bytes at once each verify them,
 * and every bundle with a new identity and proof of work is verified in full. The caller must bound
 * the number of concurrent calls and the rate per peer.
 */
public final class BundleVerifier {

  private static final byte[] SIGNATURE_CONTEXT =
      SignedBundle.SIGNATURE_CONTEXT.getBytes(StandardCharsets.US_ASCII);

  /** Position of a tombstone: earliest {@code until} first, {@code serial} makes it unique. */
  private record Expiry(long until, long serial) {}

  private static final class Known {
    private final Fingerprint fingerprint;
    private long seq;
    private ByteBuffer bundleHash;
    private long keepUntil;

    /** Its key in {@link #tombstones} while its bytes are not cached, else null. */
    private Expiry tombstone;

    private Known(Fingerprint fingerprint) {
      this.fingerprint = fingerprint;
    }
  }

  private final SuiteRegistry registry;
  private final UnixClock clock;
  private final SigSetPolicy policy;
  private final BundleLimits limits;
  private final Digest digest;

  private final Map<Fingerprint, Known> known = new LinkedHashMap<>();
  private final LinkedHashMap<Fingerprint, VerifiedBundle> cache =
      new LinkedHashMap<>(16, 0.75f, true);
  private final TreeMap<Expiry, Known> tombstones =
      new TreeMap<>(
          Comparator.comparing(Expiry::until, Comparator.naturalOrder())
              .thenComparing(Expiry::serial, Comparator.naturalOrder()));
  private final LinkedHashMap<ByteBuffer, Expiry> failed = new LinkedHashMap<>();
  private long serials;
  private long changes;

  public BundleVerifier(SuiteRegistry registry, UnixClock clock, SigSetPolicy policy) {
    this.registry = registry;
    this.clock = clock;
    this.policy = policy;
    this.limits = registry.bundleLimits();
    this.digest = registry.fixedPurposeDigest("negativeCache").orElseThrow();
  }

  /**
   * Verifies {@code SignedKeyBundle} bytes from the other side and caches the result. The cached
   * bytes are encoded anew from the signed field and the verified signatures, so that nothing
   * unsigned is kept or passed on. For a bundle that is already cached the cached one is returned.
   *
   * @throws BundleException with the reason of the rejection
   */
  public VerifiedBundle verify(byte[] signedBundle) throws BundleException {
    return verifyAnnounced(signedBundle, null, 0, null);
  }

  /**
   * {@link #verify(byte[])} for a bundle that was asked for by fingerprint: the bundle of another
   * identity is rejected right after decoding and is not cached.
   */
  public VerifiedBundle verify(byte[] signedBundle, Fingerprint expectedFingerprint)
      throws BundleException {
    return verifyAnnounced(signedBundle, Objects.requireNonNull(expectedFingerprint), 0, null);
  }

  /**
   * {@link #verify(byte[])} for a bundle that a ref announced, together with the signature its
   * sender has to prove itself with. Another fingerprint or {@code seq}, or {@code sig_keys} of
   * other algorithms than the entries of {@code signature}, are rejected right after decoding,
   * before any signature is verified and before anything is cached. The signature itself is for
   * {@link #verifySignature}.
   */
  public VerifiedBundle verify(
      byte[] signedBundle, Fingerprint expectedFingerprint, long seq, SignatureBlock signature)
      throws BundleException {
    return verifyAnnounced(
        signedBundle,
        Objects.requireNonNull(expectedFingerprint),
        seq,
        Objects.requireNonNull(signature));
  }

  /**
   * {@code expected} is null if any identity will do; {@code signature} is null without a ref, and
   * {@code seq} counts only with one.
   */
  private VerifiedBundle verifyAnnounced(
      byte[] signedBundle, Fingerprint expected, long seq, SignatureBlock signature)
      throws BundleException {
    if (signedBundle.length > limits.maxSignedBundleBytes()) {
      throw new BundleException(Reason.TOO_LARGE);
    }
    byte[] wire = signedBundle.clone();
    ByteBuffer wireHash = hash(wire);
    rejectKnownBad(wireHash);
    SignedBundle signed = SignedBundle.decode(registry, wire);
    byte[] bundle = signed.bundle();
    BundleContent content = BundleContent.decode(registry, bundle);
    Fingerprint fingerprint = content.anchor().fingerprint();
    if (expected != null
        && (!expected.equals(fingerprint) || signature != null && content.seq() != seq)) {
      throw new BundleException(Reason.UNEXPECTED_REF);
    }
    if (signature != null
        && !signature.algIds().equals(content.sigKeys().stream().map(PublicKey::algId).toList())) {
      throw new BundleException(Reason.SIGNATURE_ALGORITHMS);
    }
    ByteBuffer bundleHash = hash(bundle);

    boolean sameAsKnown = false;
    VerifiedBundle cached = null;
    synchronized (this) {
      Known previous = current(fingerprint);
      if (previous != null) {
        sameAsKnown = previous.bundleHash.equals(bundleHash);
        checkSeq(previous, content.seq(), sameAsKnown);
        if (sameAsKnown) {
          cached = cache.get(fingerprint);
        }
      }
    }
    checkValidNow(content);
    if (cached != null) {
      return cached;
    }
    // also for a known hash: a tombstone taken over by restore() does not vouch for the work
    if (!ProofOfWork.satisfies(registry, fingerprint, content.powNonce())) {
      throw new BundleException(Reason.PROOF_OF_WORK);
    }
    checkAnchorSignatures(content, bundle, signed.anchorSigs(), wireHash);
    byte[] kept = SignedBundle.encode(registry, bundle, signed.anchorSigs());
    // the policy may have changed meanwhile; asked here, outside the monitor
    checkSigSet(content);
    return accept(new VerifiedBundle(content, kept), bundleHash);
  }

  /** What a ref resolves to. */
  public enum RefState {
    /** The cached bundle of exactly this {@code seq}, acceptable now. */
    FOUND,
    /** Unknown fingerprint, a higher {@code seq}, or the bytes were evicted. */
    NEEDS_BUNDLE,
    /** A lower {@code seq} than the highest one known. */
    OUTDATED,
    /** The bundle of the ref is stored and not acceptable now. */
    REFUSED
  }

  /** The state of a ref and, only if it is {@link RefState#FOUND}, its bundle. */
  public record Resolution(RefState state, Optional<VerifiedBundle> bundle) {}

  /** Resolves a ref against the highest {@code seq} known of its fingerprint. */
  public Resolution resolve(Fingerprint fingerprint, long seq) {
    VerifiedBundle cached;
    synchronized (this) {
      Known entry = current(fingerprint);
      if (entry != null && seq < entry.seq) {
        return new Resolution(RefState.OUTDATED, Optional.empty());
      }
      cached = entry == null || seq > entry.seq ? null : cache.get(fingerprint);
    }
    if (cached == null) {
      return new Resolution(RefState.NEEDS_BUNDLE, Optional.empty());
    }
    if (!isAcceptable(cached)) {
      return new Resolution(RefState.REFUSED, Optional.empty());
    }
    return new Resolution(RefState.FOUND, Optional.of(cached));
  }

  /** Most {@code sig_keys} of a bundle, and so most entries of a signature of its identity. */
  public int maxSigKeys() {
    return limits.maxSigKeys();
  }

  /** Whether {@code not_after} and the policy accept the bundle at this moment. */
  public boolean isAcceptable(VerifiedBundle bundle) {
    try {
      checkValidNow(bundle.content());
      return true;
    } catch (BundleException e) {
      return false;
    }
  }

  /** Whether the policy accepts the signature set of this bundle at this moment. */
  public boolean acceptsSignatureSet(VerifiedBundle bundle) {
    try {
      checkSigSet(bundle.content());
      return true;
    } catch (BundleException e) {
      return false;
    }
  }

  /**
   * Whether the block is the signature of this identity over the message: one entry for every
   * algorithm of the bundle's {@code sig_keys} and no other, which is compared before anything is
   * verified, and every entry verifies. The algorithms must form a signature set of the registry.
   * Blocks while it verifies: never call it on the selector thread.
   */
  public boolean verifySignature(
      VerifiedBundle bundle, byte[] context, byte[] message, SignatureBlock block) {
    Map<AlgId, PublicKey> keys = new LinkedHashMap<>();
    bundle.content().sigKeys().forEach(key -> keys.put(key.algId(), key));
    Optional<SignatureSet> set = registry.signatureSetOf(List.copyOf(keys.keySet()));
    return set.isPresent() && set.get().verify(keys, context, message, block);
  }

  /** The cached bundle of this identity, if it is acceptable now. */
  public Optional<VerifiedBundle> find(Fingerprint fingerprint) {
    VerifiedBundle cached;
    synchronized (this) {
      cached = current(fingerprint) == null ? null : cache.get(fingerprint);
    }
    if (cached == null || !isAcceptable(cached)) {
      return Optional.empty();
    }
    return Optional.of(cached);
  }

  /**
   * {@link #find} without counting as a use: it changes neither which bundle is evicted next nor
   * what is kept of an identity.
   */
  public Optional<VerifiedBundle> peek(Fingerprint fingerprint) {
    VerifiedBundle cached = null;
    synchronized (this) {
      // a get() would reorder this access-ordered map, a walk over its values does not
      for (VerifiedBundle verified : cache.values()) {
        if (verified.fingerprint().equals(fingerprint)) {
          cached = verified;
          break;
        }
      }
    }
    return Optional.ofNullable(cached).filter(this::isAcceptable);
  }

  /**
   * The highest {@code seq} still remembered of this identity, whether or not its bundle is
   * acceptable now or its bytes are cached; 0 if nothing is remembered.
   */
  public synchronized long knownSeq(Fingerprint fingerprint) {
    Known entry = known.get(fingerprint);
    return entry == null ? 0 : entry.seq;
  }

  /** What is known about other identities now, for a {@link BundleCacheStore}. */
  public synchronized BundleCacheSnapshot snapshot() {
    List<BundleCacheSnapshot.Entry> entries = new ArrayList<>();
    for (Known entry : tombstones.values()) {
      entries.add(snapshotEntry(entry, null));
    }
    // the values of an access-ordered map, so that reading them does not change the order
    for (VerifiedBundle verified : cache.values()) {
      entries.add(snapshotEntry(known.get(verified.fingerprint()), verified.signedBundle()));
    }
    return new BundleCacheSnapshot(entries);
  }

  private static BundleCacheSnapshot.Entry snapshotEntry(Known entry, byte[] signedBundle) {
    return new BundleCacheSnapshot.Entry(
        entry.fingerprint.bytes(),
        entry.seq,
        entry.bundleHash.array(),
        entry.keepUntil,
        signedBundle);
  }

  /**
   * Takes over a stored snapshot, within the limits of this build. An entry whose retention has
   * passed or that is malformed is dropped. Bytes that do not match their entry, whose anchor
   * signatures or proof of work do not verify or that have expired leave the tombstone, so that a
   * good copy is accepted and cached again. Of an identity that is already known, also one that
   * arrived while this method ran, the higher {@code seq} and the longer retention are kept.
   *
   * <p>Verifies the anchor signatures of up to {@code bundleCacheEntries} bundles, about 2 ms each:
   * never call it on the selector thread.
   */
  public void restore(BundleCacheSnapshot snapshot) {
    long now = clock.unixSeconds();
    List<BundleCacheSnapshot.Entry> entries = snapshot.entries();
    VerifiedBundle[] usable = new VerifiedBundle[entries.size()];
    int left = limits.bundleCacheEntries();
    // from the end: the most recently used bundles are last
    for (int i = entries.size() - 1; i >= 0 && left > 0; i--) {
      if (entries.get(i).signedBundle() != null) {
        usable[i] = restored(entries.get(i), now);
        left--;
      }
    }
    synchronized (this) {
      for (int i = 0; i < entries.size(); i++) {
        takeOver(entries.get(i), usable[i], now);
      }
    }
  }

  private void takeOver(BundleCacheSnapshot.Entry stored, VerifiedBundle usable, long now) {
    byte[] fingerprintBytes = stored.fingerprint();
    byte[] bundleHash = stored.bundleHash();
    if (fingerprintBytes.length != Fingerprint.LENGTH
        || bundleHash.length != digest.length()
        || stored.seq() <= 0
        || stored.keepUntil() <= now) {
      return;
    }
    Fingerprint fingerprint = new Fingerprint(fingerprintBytes);
    changes++;
    Known entry = current(fingerprint);
    boolean newer = entry == null || stored.seq() > entry.seq;
    if (entry == null) {
      entry = new Known(fingerprint);
      known.put(fingerprint, entry);
    }
    // its position depends on keepUntil, so it is taken out before that changes
    unbury(entry);
    if (stored.keepUntil() > entry.keepUntil) {
      entry.keepUntil = stored.keepUntil();
    }
    if (newer) {
      entry.seq = stored.seq();
      entry.bundleHash = ByteBuffer.wrap(bundleHash);
      if (usable == null) {
        cache.remove(fingerprint);
      } else {
        cache.put(fingerprint, usable);
      }
    }
    if (!cache.containsKey(fingerprint)) {
      bury(entry);
    } else if (cache.size() > limits.bundleCacheEntries()) {
      evict(cache.keySet().iterator().next());
    }
  }

  /** The stored bytes of an entry, verified, or null if they are unusable. */
  private VerifiedBundle restored(BundleCacheSnapshot.Entry stored, long now) {
    try {
      SignedBundle signed = SignedBundle.decode(registry, stored.signedBundle());
      byte[] bundle = signed.bundle();
      BundleContent content = BundleContent.decode(registry, bundle);
      boolean matches =
          Arrays.equals(content.anchor().fingerprint().bytes(), stored.fingerprint())
              && content.seq() == stored.seq()
              && content.notAfter() <= stored.keepUntil()
              && content.notAfter() > now
              && hash(bundle).equals(ByteBuffer.wrap(stored.bundleHash()));
      SignatureSet set = content.anchor().signatureSet();
      if (!matches
          || !ProofOfWork.satisfies(registry, content.anchor().fingerprint(), content.powNonce())
          || !hasShapeOf(set, signed.anchorSigs())
          || !anchorSignaturesVerify(content, bundle, signed.anchorSigs())) {
        return null;
      }
      return new VerifiedBundle(
          content, SignedBundle.encode(registry, bundle, signed.anchorSigs()));
    } catch (BundleException e) {
      return null;
    }
  }

  /** Rule (c) and {@code not_after}: what depends on the policy and the time. */
  private void checkValidNow(BundleContent content) throws BundleException {
    checkSigSet(content);
    checkNotAfter(content);
  }

  private void checkSigSet(BundleContent content) throws BundleException {
    if (!policy.acceptsSigSet(content.sigKeys().stream().map(PublicKey::algId).toList())) {
      throw new BundleException(Reason.SIG_SET);
    }
  }

  private void checkNotAfter(BundleContent content) throws BundleException {
    long now = clock.unixSeconds();
    if (now >= content.notAfter()) {
      throw new BundleException(Reason.EXPIRED);
    }
    // subtracted, so that no not_after up to 2^63-1 overflows
    if (content.notAfter() - now
        > limits.maxLifetimeSeconds() + limits.notAfterToleranceSeconds()) {
      throw new BundleException(Reason.NOT_AFTER_TOO_FAR);
    }
  }

  private void checkAnchorSignatures(
      BundleContent content, byte[] bundle, SignatureBlock block, ByteBuffer wireHash)
      throws BundleException {
    SignatureSet set = content.anchor().signatureSet();
    if (!hasShapeOf(set, block)) {
      throw new BundleException(Reason.ANCHOR_SIGNATURE_SHAPE);
    }
    if (!anchorSignaturesVerify(content, bundle, block)) {
      rememberFailed(wireHash);
      throw new BundleException(Reason.ANCHOR_SIGNATURE);
    }
  }

  private static boolean anchorSignaturesVerify(
      BundleContent content, byte[] bundle, SignatureBlock block) {
    Map<AlgId, PublicKey> keys = new LinkedHashMap<>();
    content.anchor().keys().forEach(key -> keys.put(key.algId(), key));
    // verifies ascending by AlgId, which is cheapest first for the anchor sets, and stops at the
    // first failure
    return content.anchor().signatureSet().verify(keys, SIGNATURE_CONTEXT, bundle, block);
  }

  private static boolean hasShapeOf(SignatureSet set, SignatureBlock block) {
    if (!set.algIds().equals(block.algIds())) {
      return false;
    }
    for (int i = 0; i < set.members().size(); i++) {
      if (block.entries().get(i).signature().length
          != set.members().get(i).verifier().signatureLength()) {
        return false;
      }
    }
    return true;
  }

  /**
   * Stores a verified bundle unless, while its signatures were verified, a newer one arrived or it
   * expired.
   */
  private synchronized VerifiedBundle accept(VerifiedBundle verified, ByteBuffer bundleHash)
      throws BundleException {
    Fingerprint fingerprint = verified.fingerprint();
    BundleContent content = verified.content();
    checkNotAfter(content);
    Known entry = current(fingerprint);
    if (entry == null) {
      entry = new Known(fingerprint);
      known.put(fingerprint, entry);
    } else {
      boolean sameAsKnown = entry.bundleHash.equals(bundleHash);
      checkSeq(entry, content.seq(), sameAsKnown);
      VerifiedBundle cached = sameAsKnown ? cache.get(fingerprint) : null;
      if (cached != null) {
        return cached;
      }
    }
    entry.seq = content.seq();
    entry.bundleHash = bundleHash;
    unbury(entry);
    // never shorter: an older bundle that is valid longer must stay rejected
    if (content.notAfter() > entry.keepUntil) {
      entry.keepUntil = content.notAfter();
    }
    cache.put(fingerprint, verified);
    changes++;
    if (cache.size() > limits.bundleCacheEntries()) {
      evict(cache.keySet().iterator().next());
    }
    return verified;
  }

  /**
   * A lower {@code seq} than the known one is refused, also with the known hash, which a restored
   * entry may carry with another {@code seq}; an equal one only with the known hash.
   */
  private static void checkSeq(Known known, long seq, boolean sameAsKnown) throws BundleException {
    if (seq < known.seq || seq == known.seq && !sameAsKnown) {
      throw new BundleException(Reason.SEQ_NOT_HIGHER);
    }
  }

  /**
   * Rises whenever a bundle is taken into the stores, so that a caller can tell whether a {@link
   * #snapshot()} differs from an earlier one. Use of a bundle does not count.
   */
  public synchronized long changeCount() {
    return changes;
  }

  /** Drops the bytes and keeps the tombstone. */
  private void evict(Fingerprint fingerprint) {
    cache.remove(fingerprint);
    bury(known.get(fingerprint));
  }

  private void unbury(Known entry) {
    if (entry.tombstone != null) {
      tombstones.remove(entry.tombstone);
      entry.tombstone = null;
    }
  }

  private void bury(Known entry) {
    entry.tombstone = new Expiry(entry.keepUntil, serials++);
    tombstones.put(entry.tombstone, entry);
    long now = clock.unixSeconds();
    while (!tombstones.isEmpty()
        && (tombstones.size() > limits.tombstoneEntries()
            || tombstones.firstKey().until() <= now)) {
      known.remove(tombstones.remove(tombstones.firstKey()).fingerprint);
    }
  }

  /** The entry of an identity; one whose retention has passed is dropped. */
  private Known current(Fingerprint fingerprint) {
    Known entry = known.get(fingerprint);
    if (entry == null || clock.unixSeconds() < entry.keepUntil) {
      return entry;
    }
    known.remove(fingerprint);
    cache.remove(fingerprint);
    unbury(entry);
    return null;
  }

  private synchronized void rejectKnownBad(ByteBuffer wireHash) throws BundleException {
    Expiry expiry = failed.get(wireHash);
    if (expiry != null && clock.unixSeconds() < expiry.until()) {
      throw new BundleException(Reason.KNOWN_BAD);
    }
  }

  /**
   * Only failed signature verifications are remembered: cheap rejections would let anyone flush the
   * cache, and those for time, {@code seq} or rule (c) may not hold later.
   */
  private synchronized void rememberFailed(ByteBuffer wireHash) {
    failed.remove(wireHash);
    failed.put(wireHash, new Expiry(clock.unixSeconds() + limits.negativeCacheSeconds(), 0));
    // insertion order is expiry order, so the oldest goes first
    if (failed.size() > limits.negativeCacheEntries()) {
      failed.remove(failed.keySet().iterator().next());
    }
  }

  /** How many entries the stores hold, for the tests of their bookkeeping. */
  record Sizes(int known, int cached, int tombstones, int negative) {}

  synchronized Sizes sizes() {
    return new Sizes(known.size(), cache.size(), tombstones.size(), failed.size());
  }

  private ByteBuffer hash(byte[] bytes) {
    return ByteBuffer.wrap(digest.hash(bytes));
  }
}
