package im.redpanda.crypto.identity;

import static im.redpanda.crypto.identity.TestIdentity.HOP_KEY;
import static im.redpanda.crypto.identity.TestIdentity.SIG_KEYS;
import static im.redpanda.crypto.identity.TestIdentity.SUITES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.ByteString;
import com.google.protobuf.UnknownFieldSet;
import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.SignatureBlock;
import im.redpanda.crypto.identity.BundleException.Reason;
import im.redpanda.crypto.proto.CryptoProtoCodec;
import im.redpanda.crypto.proto.KeyBundle;
import im.redpanda.crypto.proto.SignedKeyBundle;
import im.redpanda.crypto.suite.BundleLimits;
import im.redpanda.crypto.suite.Protocol24Suites;
import im.redpanda.crypto.suite.SignatureSet;
import im.redpanda.crypto.suite.SuiteRegistry;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.InvalidKeyException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;

class BundleVerifierTest {

  private static final AlgId ED25519 = AlgId.of(0x0201);
  private static final AlgId ML_DSA = AlgId.of(0x0203);
  private static final AlgId SLH_DSA = AlgId.of(0x0210);

  private static final long DAY = 24 * 60 * 60;
  private static final long START = 1_800_000_000L;
  private static final long NOT_AFTER = START + 10 * DAY;

  private long now = START;
  private boolean policyAccepts = true;

  private CountingRegistry counting;
  private BundleVerifier verifier;

  BundleVerifierTest() {
    limits(8, 8, 8);
  }

  /** Small stores; everything else as in the registry. */
  private void limits(int cache, int tombstones, int negative) {
    BundleLimits real = Protocol24Suites.registry().bundleLimits();
    counting =
        new CountingRegistry(
            new BundleLimits(
                real.maxSignedBundleBytes(),
                real.maxLifetimeSeconds(),
                real.notAfterToleranceSeconds(),
                real.renewAfterSeconds(),
                real.powNonceLength(),
                real.powLeadingZeroBits(),
                real.maxKemKeys(),
                real.maxSigKeys(),
                real.maxAnchorSigs(),
                real.maxSuites(),
                cache,
                tombstones,
                negative,
                real.negativeCacheSeconds()));
    verifier = new BundleVerifier(counting.registry, () -> now, ids -> policyAccepts);
  }

  /** An anchor of its own per number, with the keys that sign for it. */
  private final class Identity {
    final Map<AlgId, PrivateKey> privateKeys = new LinkedHashMap<>();
    final IdentityAnchor anchor;
    final byte[] nonce;

    Identity(int number) {
      this(counting.registry, number);
    }

    Identity(SuiteRegistry registry, int number) {
      List<PublicKey> publicKeys = new ArrayList<>();
      for (SignatureSet.Member member :
          registry.anchorSet("anchor-node-v1").orElseThrow().members()) {
        byte[] seed = new byte[member.signer().seedLength()];
        Arrays.fill(seed, (byte) number);
        var pair = member.signer().deriveKeyPair(seed, new byte[0]);
        privateKeys.put(member.algId(), pair.privateKey());
        publicKeys.add(pair.publicKey());
      }
      this.anchor = IdentityAnchor.of(registry, publicKeys);
      this.nonce = ProofOfWork.search(registry, anchor.fingerprint());
    }

    Fingerprint fingerprint() {
      return anchor.fingerprint();
    }

    byte[] content(long seq, long notAfter) {
      return BundleContent.encode(
              counting.registry, anchor, nonce, seq, notAfter, SIG_KEYS, List.of(HOP_KEY), SUITES)
          .bytes();
    }

    byte[] sign(byte[] content) {
      try {
        return SignedBundle.encode(
            counting.registry,
            content,
            anchor
                .signatureSet()
                .sign(privateKeys, "key bundle".getBytes(StandardCharsets.US_ASCII), content));
      } catch (InvalidKeyException e) {
        throw new IllegalStateException(e);
      }
    }

    byte[] bundle(long seq) {
      return sign(content(seq, NOT_AFTER));
    }

    byte[] bundle(long seq, long notAfter) {
      return sign(content(seq, notAfter));
    }
  }

  @Test
  void aValidBundleIsVerifiedOnceCheapestSignatureFirst() throws Exception {
    Identity a = new Identity(1);
    byte[] wire = a.bundle(5);

    VerifiedBundle verified = verifier.verify(wire);

    assertThat(counting.verified).containsExactly(ED25519, ML_DSA, SLH_DSA);
    assertThat(verified.fingerprint()).isEqualTo(a.fingerprint());
    assertThat(verified.content().seq()).isEqualTo(5);
    assertThat(verified.signedBundle()).isEqualTo(wire);
    assertThat(verifier.find(a.fingerprint())).contains(verified);

    assertThat(accepted(wire)).isZero();
    assertThat(Protocol24Suites.nodeAnchorSet().algIds()).containsExactly(ED25519, ML_DSA, SLH_DSA);
  }

  @Test
  void anotherRefThanAnnouncedIsRejectedBeforeAnySignatureAndNothingIsKept() throws Exception {
    Identity a = new Identity(1);
    Identity b = new Identity(2);
    byte[] wire = a.bundle(5);

    for (var ref : List.of(Map.entry(b.fingerprint(), 5L), Map.entry(a.fingerprint(), 6L))) {
      assertThatThrownBy(
              () -> verifier.verify(wire, ref.getKey(), ref.getValue(), signedBy(ED25519, ML_DSA)))
          .isInstanceOfSatisfying(
              BundleException.class, e -> assertThat(e.reason()).isEqualTo(Reason.UNEXPECTED_REF));
    }

    assertThat(counting.verified).isEmpty();
    assertThat(verifier.sizes()).isEqualTo(new BundleVerifier.Sizes(0, 0, 0, 0));
    assertThat(verifier.verify(wire, a.fingerprint(), 5, signedBy(ED25519, ML_DSA)).content().seq())
        .isEqualTo(5);
  }

  @Test
  void otherSigningAlgorithmsThanTheSignatureNamesAreRejectedBeforeAnySignature() throws Exception {
    Identity a = new Identity(1);
    byte[] wire = a.bundle(5);
    List<SignatureBlock> others =
        List.of(
            signedBy(ED25519),
            signedBy(ML_DSA),
            signedBy(ED25519, SLH_DSA),
            signedBy(ED25519, ML_DSA, SLH_DSA));

    for (SignatureBlock other : others) {
      assertThatThrownBy(() -> verifier.verify(wire, a.fingerprint(), 5, other))
          .isInstanceOfSatisfying(
              BundleException.class,
              e -> assertThat(e.reason()).isEqualTo(Reason.SIGNATURE_ALGORITHMS));
    }

    assertThat(counting.verified).isEmpty();
    assertThat(verifier.sizes()).isEqualTo(new BundleVerifier.Sizes(0, 0, 0, 0));
  }

  private static SignatureBlock signedBy(AlgId... algIds) {
    return new SignatureBlock(
        Arrays.stream(algIds).map(id -> new SignatureBlock.Entry(id, new byte[1])).toList());
  }

  @Test
  void aRefResolvesToTheCachedBundleOfTheHighestSeqOnly() throws Exception {
    limits(1, 8, 8);
    Identity a = new Identity(1);
    assertThat(verifier.resolve(a.fingerprint(), 5).state())
        .isEqualTo(BundleVerifier.RefState.NEEDS_BUNDLE);
    VerifiedBundle verified = verifier.verify(a.bundle(5));

    assertThat(verifier.resolve(a.fingerprint(), 5).bundle()).contains(verified);
    assertThat(verifier.resolve(a.fingerprint(), 4).state())
        .isEqualTo(BundleVerifier.RefState.OUTDATED);
    assertThat(verifier.resolve(a.fingerprint(), 6).state())
        .isEqualTo(BundleVerifier.RefState.NEEDS_BUNDLE);
    policyAccepts = false;
    assertThat(verifier.resolve(a.fingerprint(), 5).state())
        .isEqualTo(BundleVerifier.RefState.REFUSED);
    policyAccepts = true;

    // evicted: the seq is remembered, the bytes are not
    verifier.verify(new Identity(2).bundle(5));
    assertThat(verifier.resolve(a.fingerprint(), 5).state())
        .isEqualTo(BundleVerifier.RefState.NEEDS_BUNDLE);
    assertThat(verifier.resolve(a.fingerprint(), 4).state())
        .isEqualTo(BundleVerifier.RefState.OUTDATED);
  }

  @Test
  void cheapRejectionsVerifyNoSignature() throws Exception {
    Identity a = new Identity(1);
    byte[] content = a.content(5, NOT_AFTER);

    assertRejected(new byte[57345], Reason.TOO_LARGE, 0);
    assertRejected(new byte[] {1, 2, 3}, Reason.MALFORMED, 0);
    // rule (a): the first anchor key twice
    byte[] tlv = a.anchor.tlv();
    ByteBuffer twice = ByteBuffer.allocate(36 + tlv.length).put(tlv, 0, 36).put(tlv);
    assertRejected(
        a.sign(edited(content, b -> b.setIdentityTlv(ByteString.copyFrom(twice.array())))),
        Reason.ANCHOR_ORDER,
        0);
    // rule (b): only Ed25519
    assertRejected(
        a.sign(edited(content, b -> b.setIdentityTlv(ByteString.copyFrom(tlv, 0, 36)))),
        Reason.ANCHOR_SET,
        0);
    assertRejected(a.sign(edited(content, b -> b.clearSigKeys())), Reason.SIG_KEY_COUNT, 0);
    assertRejected(a.sign(edited(content, b -> b.setSeq(0))), Reason.SEQ, 0);
    byte[] noWork = withoutWork(a);
    assertRejected(
        a.sign(edited(content, b -> b.setPowNonce(ByteString.copyFrom(noWork)))),
        Reason.PROOF_OF_WORK,
        0);
  }

  @Test
  void aSignatureBlockOfAnotherShapeIsRejectedUnverified() throws Exception {
    Identity a = new Identity(1);
    byte[] wire = a.bundle(5);
    List<SignatureBlock.Entry> entries = entries(wire);

    byte[] missing = withSignatures(wire, entries.subList(0, 2));
    List<SignatureBlock.Entry> shortened = new ArrayList<>(entries);
    shortened.set(2, new SignatureBlock.Entry(SLH_DSA, new byte[29791]));

    assertRejected(missing, Reason.ANCHOR_SIGNATURE_SHAPE, 0);
    assertRejected(withSignatures(wire, shortened), Reason.ANCHOR_SIGNATURE_SHAPE, 0);
    // not remembered as failed: the same answer again, not KNOWN_BAD
    assertRejected(missing, Reason.ANCHOR_SIGNATURE_SHAPE, 0);
  }

  @Test
  void ruleCIsNotRemembered() throws Exception {
    byte[] wire = new Identity(1).bundle(5);
    policyAccepts = false;

    assertRejected(wire, Reason.SIG_SET, 0);

    policyAccepts = true;
    assertThat(accepted(wire)).isEqualTo(3);
  }

  @Test
  void theSigSetPolicySeesTheAlgorithmsOfTheSigKeys() throws Exception {
    List<List<AlgId>> asked = new ArrayList<>();
    verifier =
        new BundleVerifier(
            counting.registry,
            () -> now,
            ids -> {
              asked.add(ids);
              return true;
            });

    verifier.verify(new Identity(1).bundle(5));

    // before the signatures are verified and again when the bundle is stored
    assertThat(asked).containsExactly(List.of(ED25519, ML_DSA), List.of(ED25519, ML_DSA));
  }

  @Test
  void aCachedBundleIsCheckedAgainForPolicyAndTime() throws Exception {
    Identity a = new Identity(1);
    byte[] wire = a.bundle(5);
    verifier.verify(wire);

    policyAccepts = false;
    assertRejected(wire, Reason.SIG_SET, 0);
    assertThat(verifier.find(a.fingerprint())).isEmpty();

    policyAccepts = true;
    now = NOT_AFTER - 1;
    assertThat(accepted(wire)).isZero();
    assertThat(verifier.find(a.fingerprint())).isPresent();

    now = NOT_AFTER;
    assertThat(verifier.find(a.fingerprint())).isEmpty();
    assertRejected(wire, Reason.EXPIRED, 0);
  }

  @Test
  void boundsOfNotAfter() throws Exception {
    long latest = START + 31 * DAY;

    assertRejected(new Identity(1).bundle(1, START), Reason.EXPIRED, 0);
    assertRejected(new Identity(2).bundle(1, latest + 1), Reason.NOT_AFTER_TOO_FAR, 0);
    assertRejected(new Identity(3).bundle(1, Long.MAX_VALUE), Reason.NOT_AFTER_TOO_FAR, 0);
    assertThat(accepted(new Identity(4).bundle(1, START + 1))).isEqualTo(3);
    assertThat(accepted(new Identity(5).bundle(1, latest))).isEqualTo(3);
  }

  @Test
  void seqMustRise() throws Exception {
    Identity a = new Identity(1);
    verifier.verify(a.bundle(5));
    counting.verified.clear();

    assertRejected(a.bundle(4), Reason.SEQ_NOT_HIGHER, 0);
    assertRejected(a.bundle(5, NOT_AFTER + 1), Reason.SEQ_NOT_HIGHER, 0);
    assertThat(accepted(a.bundle(6))).isEqualTo(3);
    assertThat(verifier.find(a.fingerprint()).orElseThrow().content().seq()).isEqualTo(6);
  }

  @Test
  void aBadSignatureStopsAtOnceAndIsRemembered() throws Exception {
    Identity a = new Identity(1);
    byte[] wire = a.bundle(5);

    for (int member = 0; member < 3; member++) {
      byte[] bad = corrupted(wire, member);
      assertRejected(bad, Reason.ANCHOR_SIGNATURE, member + 1);
      assertRejected(bad, Reason.KNOWN_BAD, 0);
    }

    assertThat(accepted(wire)).isEqualTo(3);
    assertThat(verifier.find(a.fingerprint()).orElseThrow().signedBundle()).isEqualTo(wire);
  }

  @Test
  void aCorruptedCopyLeavesTheCachedBytes() throws Exception {
    Identity a = new Identity(1);
    byte[] wire = a.bundle(5);
    verifier.verify(wire);
    counting.verified.clear();

    // the same signed field: answered from the cache, whatever the signatures look like
    assertThat(verifier.verify(corrupted(wire, 2)).signedBundle()).isEqualTo(wire);

    assertThat(counting.verified).isEmpty();
    assertThat(verifier.find(a.fingerprint()).orElseThrow().signedBundle()).isEqualTo(wire);
  }

  @Test
  void peekDoesNotCountAsAUseAndAnExpiredBundleKeepsItsSeq() throws Exception {
    limits(2, 8, 8);
    Identity a = new Identity(1);
    Identity b = new Identity(2);
    verifier.verify(a.bundle(5));
    verifier.verify(b.bundle(1));

    assertThat(verifier.peek(a.fingerprint())).isPresent();
    verifier.verify(new Identity(3).bundle(1));
    // a was peeked at and is still the one to go first
    assertThat(verifier.peek(a.fingerprint())).isEmpty();
    assertThat(verifier.knownSeq(a.fingerprint())).isEqualTo(5);

    now = NOT_AFTER;
    assertThat(verifier.peek(b.fingerprint())).isEmpty();
    assertThat(verifier.knownSeq(b.fingerprint())).isEqualTo(1);
  }

  @Test
  void anEvictedBundleIsAcceptedAgainAndCachedAgain() throws Exception {
    limits(1, 8, 8);
    Identity a = new Identity(1);
    byte[] wire = a.bundle(5);
    verifier.verify(wire);
    verifier.verify(new Identity(2).bundle(1));
    counting.verified.clear();
    assertThat(verifier.find(a.fingerprint())).isEmpty();

    assertRejected(a.bundle(4), Reason.SEQ_NOT_HIGHER, 0);
    assertThat(accepted(wire)).isEqualTo(3);
    assertThat(verifier.find(a.fingerprint())).isPresent();
    assertThat(accepted(wire)).isZero();
  }

  @Test
  void anEvictedBundleWithABadSignatureIsRejectedAndRemembered() throws Exception {
    limits(1, 8, 8);
    Identity a = new Identity(1);
    byte[] wire = a.bundle(5);
    verifier.verify(wire);
    verifier.verify(new Identity(2).bundle(1));
    counting.verified.clear();

    assertRejected(corrupted(wire, 2), Reason.ANCHOR_SIGNATURE, 3);
    assertRejected(corrupted(wire, 2), Reason.KNOWN_BAD, 0);
    assertThat(verifier.find(a.fingerprint())).isEmpty();
    assertThat(accepted(wire)).isEqualTo(3);
  }

  @Test
  void anEvictedBundleIsAcceptedInAnyOuterEncoding() throws Exception {
    limits(1, 8, 8);
    Identity a = new Identity(1);
    byte[] wire = a.bundle(5);
    verifier.verify(wire);
    verifier.verify(new Identity(2).bundle(1));
    byte[] other = withUnknownField(splitSignatures(wire), 1);
    counting.verified.clear();

    assertThat(other).isNotEqualTo(wire);
    assertThat(verifier.verify(other).signedBundle()).isEqualTo(wire);
    assertThat(counting.verified).hasSize(3);
  }

  @Test
  void unsignedFieldsAreNotKept() throws Exception {
    Identity a = new Identity(1);
    byte[] wire = a.bundle(5);
    SignedKeyBundle message = SignedKeyBundle.parseFrom(wire);
    var sigs = message.getAnchorSigs().toBuilder();
    sigs.setSigs(0, sigs.getSigs(0).toBuilder().setUnknownFields(unknownField(7)));
    byte[] padded =
        withUnknownField(message.toBuilder().setAnchorSigs(sigs).build().toByteArray(), 1);

    assertThat(padded.length).isGreaterThan(wire.length);
    assertThat(verifier.verify(padded).signedBundle()).isEqualTo(wire);
    assertThat(verifier.find(a.fingerprint()).orElseThrow().signedBundle()).isEqualTo(wire);
  }

  @Test
  void thePolicyIsAskedOutsideTheMonitor() throws Exception {
    AtomicInteger asked = new AtomicInteger();
    verifier =
        new BundleVerifier(
            counting.registry,
            () -> now,
            ids -> {
              // would time out if the caller held the monitor, which sizes() takes
              onAnotherThread(() -> verifier.sizes());
              asked.incrementAndGet();
              return true;
            });
    Identity a = new Identity(1);

    verifier.verify(a.bundle(5));
    assertThat(verifier.find(a.fingerprint())).isPresent();

    assertThat(asked).hasValue(3);
  }

  /**
   * The signed field is kept as it came: with a field this build does not know and in another order
   * than protobuf writes.
   */
  @Test
  void theSignedFieldIsKeptByteForByte() throws Exception {
    Identity a = new Identity(1);
    byte[] known = a.content(5, NOT_AFTER);
    byte[] seqLast =
        concat(
            edited(known, b -> b.clearSeq()),
            KeyBundle.newBuilder().setSeq(5).build().toByteArray());
    byte[] content = concat(seqLast, unknownFieldBytes(1));
    assertThat(KeyBundle.parseFrom(content).toByteArray()).isNotEqualTo(content);

    byte[] kept = verifier.verify(a.sign(content)).signedBundle();

    assertThat(SignedKeyBundle.parseFrom(kept).getBundle().toByteArray()).isEqualTo(content);
  }

  @Test
  void theSizeLimitIsInclusive() throws Exception {
    byte[] wire = new Identity(1).bundle(5);
    int max = counting.registry.bundleLimits().maxSignedBundleBytes();
    // tag and length of the padding field take four bytes
    byte[] padded = withPadding(wire, max - wire.length - 4);
    assertThat(padded).hasSize(max);

    assertThat(accepted(padded)).isEqualTo(3);
  }

  @Test
  void theCheapChecksRunInTheirOrder() throws Exception {
    Identity a = new Identity(1);
    byte[] noWork = withoutWork(a);
    Consumer<KeyBundle.Builder> spoil = b -> b.setPowNonce(ByteString.copyFrom(noWork));
    byte[] expiredWithoutWork = a.sign(edited(a.content(5, START), spoil));
    byte[] withoutWork = a.sign(edited(a.content(5, NOT_AFTER), spoil));
    byte[] withoutWorkAndTwoSignatures =
        withSignatures(withoutWork, entries(withoutWork).subList(0, 2));

    policyAccepts = false;
    assertRejected(expiredWithoutWork, Reason.SIG_SET, 0);
    policyAccepts = true;
    assertRejected(expiredWithoutWork, Reason.EXPIRED, 0);
    assertRejected(withoutWorkAndTwoSignatures, Reason.PROOF_OF_WORK, 0);
  }

  @Test
  void thePolicyIsAskedAgainAfterTheVerification() throws Exception {
    Identity a = new Identity(1);
    counting.duringNextVerify = () -> policyAccepts = false;

    assertRejected(a.bundle(5), Reason.SIG_SET, 3);

    assertThat(verifier.sizes()).isEqualTo(new BundleVerifier.Sizes(0, 0, 0, 0));
  }

  @Test
  void theTimeIsCheckedAgainAfterTheVerification() throws Exception {
    Identity a = new Identity(1);
    counting.duringNextVerify = () -> now = NOT_AFTER;

    assertRejected(a.bundle(5), Reason.EXPIRED, 3);

    assertThat(verifier.sizes()).isEqualTo(new BundleVerifier.Sizes(0, 0, 0, 0));
  }

  @Test
  void aCorruptedCopyOfACachedBundleTakesNoPlaceInTheNegativeCache() throws Exception {
    limits(8, 8, 1);
    Identity a = new Identity(1);
    byte[] wire = a.bundle(5);
    verifier.verify(wire);
    byte[] bad = corrupted(new Identity(2).bundle(1), 0);
    assertRejected(bad, Reason.ANCHOR_SIGNATURE, 1);

    assertThat(accepted(corrupted(wire, 2))).isZero();

    assertRejected(bad, Reason.KNOWN_BAD, 0);
  }

  @Test
  void aBundleThatFailsAgainIsRememberedAsTheNewest() throws Exception {
    limits(8, 8, 2);
    byte[] first = corrupted(new Identity(1).bundle(1), 0);
    byte[] second = corrupted(new Identity(2).bundle(1), 0);
    byte[] third = corrupted(new Identity(3).bundle(1), 0);
    assertRejected(first, Reason.ANCHOR_SIGNATURE, 1);
    now += 1;
    assertRejected(second, Reason.ANCHOR_SIGNATURE, 1);
    now += 599;
    assertRejected(first, Reason.ANCHOR_SIGNATURE, 1);

    assertRejected(third, Reason.ANCHOR_SIGNATURE, 1);

    assertRejected(first, Reason.KNOWN_BAD, 0);
  }

  @Test
  void anEvictionAlsoDropsTheExpiredTombstones() throws Exception {
    limits(1, 8, 8);
    verifier.verify(new Identity(1).bundle(1, START + DAY));
    verifier.verify(new Identity(2).bundle(1));
    now = START + DAY;

    verifier.verify(new Identity(3).bundle(1));

    assertThat(verifier.sizes()).isEqualTo(new BundleVerifier.Sizes(2, 1, 1, 0));
  }

  @Test
  void reencodingABadBundleCostsTheVerificationsUpToTheFailureEachTime() throws Exception {
    Identity a = new Identity(1);
    byte[] bad = corrupted(a.bundle(5), 0);
    byte[] badLast = corrupted(a.bundle(5), 2);
    assertRejected(bad, Reason.ANCHOR_SIGNATURE, 1);
    assertRejected(badLast, Reason.ANCHOR_SIGNATURE, 3);

    assertRejected(withUnknownField(bad, 1), Reason.ANCHOR_SIGNATURE, 1);
    assertRejected(withUnknownField(badLast, 1), Reason.ANCHOR_SIGNATURE, 3);
  }

  @Test
  void cheapRejectionsDoNotFlushTheNegativeCache() throws Exception {
    limits(8, 8, 1);
    Identity a = new Identity(1);
    verifier.verify(a.bundle(5));
    byte[] bad = corrupted(new Identity(2).bundle(1), 0);
    counting.verified.clear();
    assertRejected(bad, Reason.ANCHOR_SIGNATURE, 1);

    assertRejected(a.bundle(4), Reason.SEQ_NOT_HIGHER, 0);
    assertRejected(new Identity(3).bundle(1, START), Reason.EXPIRED, 0);
    assertRejected(new byte[] {1, 2, 3}, Reason.MALFORMED, 0);
    Identity c = new Identity(4);
    byte[] noWork = withoutWork(c);
    assertRejected(
        c.sign(edited(c.content(1, NOT_AFTER), b -> b.setPowNonce(ByteString.copyFrom(noWork)))),
        Reason.PROOF_OF_WORK,
        0);
    policyAccepts = false;
    assertRejected(new Identity(5).bundle(1), Reason.SIG_SET, 0);

    assertRejected(bad, Reason.KNOWN_BAD, 0);
  }

  @Test
  void theNegativeCacheIsBoundedAndExpires() throws Exception {
    limits(8, 8, 2);
    byte[] first = corrupted(new Identity(1).bundle(1), 0);
    byte[] second = corrupted(new Identity(2).bundle(1), 0);
    byte[] third = corrupted(new Identity(3).bundle(1), 0);
    assertRejected(first, Reason.ANCHOR_SIGNATURE, 1);
    assertRejected(second, Reason.ANCHOR_SIGNATURE, 1);
    assertRejected(third, Reason.ANCHOR_SIGNATURE, 1);

    assertRejected(second, Reason.KNOWN_BAD, 0);
    assertRejected(third, Reason.KNOWN_BAD, 0);
    assertRejected(first, Reason.ANCHOR_SIGNATURE, 1);

    now += 599;
    assertRejected(third, Reason.KNOWN_BAD, 0);
    now += 1;
    assertRejected(third, Reason.ANCHOR_SIGNATURE, 1);
  }

  @Test
  void theCacheDropsTheLeastRecentlyUsedBundle() throws Exception {
    limits(2, 8, 8);
    Identity a = new Identity(1);
    Identity b = new Identity(2);
    Identity c = new Identity(3);
    verifier.verify(a.bundle(1));
    verifier.verify(b.bundle(1));
    assertThat(verifier.find(a.fingerprint())).isPresent();

    verifier.verify(c.bundle(1));

    assertThat(verifier.find(a.fingerprint())).isPresent();
    assertThat(verifier.find(b.fingerprint())).isEmpty();
    assertThat(verifier.find(c.fingerprint())).isPresent();
  }

  @Test
  void anOlderLongerBundleStaysRejectedAfterTheNewerOneExpired() throws Exception {
    Identity a = new Identity(1);
    byte[] older = a.bundle(1, START + 20 * DAY);
    verifier.verify(a.bundle(2, START + 30 * DAY));
    verifier.verify(a.bundle(3, START + DAY));
    counting.verified.clear();

    now = START + 2 * DAY;
    assertThat(verifier.find(a.fingerprint())).isEmpty();
    assertRejected(older, Reason.SEQ_NOT_HIGHER, 0);

    // the retention is the latest not_after ever accepted
    now = START + 30 * DAY - 1;
    assertRejected(a.bundle(1, START + 40 * DAY), Reason.SEQ_NOT_HIGHER, 0);
    now = START + 30 * DAY;
    assertThat(accepted(a.bundle(1, START + 40 * DAY))).isEqualTo(3);
  }

  @Test
  void theTombstonesAreBoundedAndTheEarliestGoesFirst() throws Exception {
    limits(1, 2, 8);
    Identity a = new Identity(1);
    Identity b = new Identity(2);
    Identity c = new Identity(3);
    verifier.verify(a.bundle(5, START + 2 * DAY));
    verifier.verify(b.bundle(5, START + DAY));
    verifier.verify(c.bundle(5, START + 3 * DAY));
    // a, b and c are tombstones now, one too many: b has the earliest retention
    verifier.verify(new Identity(4).bundle(1));
    counting.verified.clear();

    assertRejected(a.bundle(4), Reason.SEQ_NOT_HIGHER, 0);
    assertRejected(c.bundle(4), Reason.SEQ_NOT_HIGHER, 0);
    assertThat(accepted(b.bundle(4))).isEqualTo(3);
  }

  @Test
  void anExpiredTombstoneIsForgotten() throws Exception {
    limits(1, 8, 8);
    Identity a = new Identity(1);
    verifier.verify(a.bundle(5, START + DAY));
    verifier.verify(new Identity(2).bundle(1));
    counting.verified.clear();

    now = START + DAY - 1;
    assertRejected(a.bundle(4), Reason.SEQ_NOT_HIGHER, 0);
    now = START + DAY;
    assertThat(accepted(a.bundle(4))).isEqualTo(3);
  }

  @Test
  void aHigherSeqAcceptedDuringTheVerificationWins() throws Exception {
    Identity a = new Identity(1);
    byte[] five = a.bundle(5);
    byte[] six = a.bundle(6);
    counting.duringNextVerify = () -> verifyOnAnotherThread(six);

    assertRejected(five, Reason.SEQ_NOT_HIGHER, 6);

    assertThat(verifier.find(a.fingerprint()).orElseThrow().content().seq()).isEqualTo(6);
  }

  @Test
  void anotherContentWithTheSameSeqAcceptedDuringTheVerificationWins() throws Exception {
    Identity a = new Identity(1);
    byte[] other = a.bundle(5, NOT_AFTER + 1);
    counting.duringNextVerify = () -> verifyOnAnotherThread(other);

    assertRejected(a.bundle(5), Reason.SEQ_NOT_HIGHER, 6);

    assertThat(verifier.find(a.fingerprint()).orElseThrow().signedBundle()).isEqualTo(other);
  }

  @Test
  void theSameContentAcceptedDuringTheVerificationIsReturned() throws Exception {
    Identity a = new Identity(1);
    byte[] wire = a.bundle(5);
    byte[] other = withUnknownField(wire, 1);
    List<VerifiedBundle> first = new ArrayList<>();
    counting.duringNextVerify =
        () -> {
          verifyOnAnotherThread(other);
          first.add(verifier.find(a.fingerprint()).orElseThrow());
        };

    VerifiedBundle second = verifier.verify(wire);

    assertThat(second).isSameAs(first.get(0));
  }

  @Test
  void aSnapshotRestoresCachedBundlesAndTombstones() throws Exception {
    limits(1, 8, 8);
    Identity a = new Identity(1);
    Identity b = new Identity(2);
    byte[] wireA = a.bundle(5);
    byte[] wireB = b.bundle(5);
    verifier.verify(wireA);
    verifier.verify(wireB);
    BundleCacheSnapshot snapshot = verifier.snapshot();
    counting.verified.clear();

    BundleVerifier restarted = new BundleVerifier(counting.registry, () -> now, ids -> true);
    restarted.restore(snapshot);
    verifier = restarted;

    // the one cached bundle is verified again, the tombstone has nothing to verify
    assertThat(counting.verified).containsExactly(ED25519, ML_DSA, SLH_DSA);
    counting.verified.clear();
    assertThat(verifier.find(a.fingerprint())).isEmpty();
    assertThat(verifier.find(b.fingerprint()).orElseThrow().signedBundle()).isEqualTo(wireB);
    assertRejected(a.bundle(4), Reason.SEQ_NOT_HIGHER, 0);
    assertRejected(b.bundle(4), Reason.SEQ_NOT_HIGHER, 0);
    assertThat(accepted(wireB)).isZero();
    assertThat(accepted(wireA)).isEqualTo(3);
  }

  @Test
  void restoreDropsWhatHasExpiredAndKeepsTheTombstoneOfUnusableBytes() throws Exception {
    Identity a = new Identity(1);
    Identity b = new Identity(2);
    Identity c = new Identity(3);
    verifier.verify(a.bundle(5, START + DAY));
    verifier.verify(b.bundle(5));
    verifier.verify(c.bundle(5, START + 20 * DAY));
    // c's newer bundle expires before the older one would
    verifier.verify(c.bundle(6, START + DAY));
    List<BundleCacheSnapshot.Entry> entries = new ArrayList<>();
    for (BundleCacheSnapshot.Entry entry : verifier.snapshot().entries()) {
      byte[] wire = entry.signedBundle();
      if (new Fingerprint(entry.fingerprint()).equals(b.fingerprint())) {
        wire = new byte[] {1, 2, 3};
      }
      entries.add(
          new BundleCacheSnapshot.Entry(
              entry.fingerprint(), entry.seq(), entry.bundleHash(), entry.keepUntil(), wire));
    }
    entries.add(new BundleCacheSnapshot.Entry(new byte[3], 1, new byte[32], START + DAY, null));
    now = START + 2 * DAY;

    BundleVerifier restarted = new BundleVerifier(counting.registry, () -> now, ids -> true);
    restarted.restore(new BundleCacheSnapshot(entries));
    verifier = restarted;
    counting.verified.clear();

    assertThat(verifier.snapshot().entries())
        .hasSize(2)
        .allMatch(entry -> entry.signedBundle() == null);
    assertRejected(b.bundle(4), Reason.SEQ_NOT_HIGHER, 0);
    assertRejected(c.bundle(5), Reason.SEQ_NOT_HIGHER, 0);
    assertThat(accepted(a.bundle(4))).isEqualTo(3);
  }

  @Test
  void aStoredBundleWithABadSignatureLeavesTheTombstoneAndAGoodCopyIsCachedAgain()
      throws Exception {
    Identity a = new Identity(1);
    byte[] wire = a.bundle(5);
    verifier.verify(wire);
    BundleCacheSnapshot.Entry entry = verifier.snapshot().entries().get(0);
    BundleCacheSnapshot damaged =
        new BundleCacheSnapshot(
            List.of(
                new BundleCacheSnapshot.Entry(
                    entry.fingerprint(),
                    entry.seq(),
                    entry.bundleHash(),
                    entry.keepUntil(),
                    corrupted(entry.signedBundle(), 2))));
    limits(8, 8, 8);
    verifier.restore(damaged);
    counting.verified.clear();

    assertThat(verifier.find(a.fingerprint())).isEmpty();
    assertThat(verifier.snapshot().entries()).hasSize(1);
    assertThat(verifier.snapshot().entries().get(0).signedBundle()).isNull();
    assertRejected(a.bundle(4), Reason.SEQ_NOT_HIGHER, 0);
    assertThat(accepted(wire)).isEqualTo(3);
    assertThat(verifier.find(a.fingerprint()).orElseThrow().signedBundle()).isEqualTo(wire);
    assertThat(verifier.snapshot().entries().get(0).signedBundle()).isEqualTo(wire);
  }

  @Test
  void bytesThatDoNotMatchTheirEntryAreNotRestored() throws Exception {
    Identity a = new Identity(1);
    verifier.verify(a.bundle(5));
    BundleCacheSnapshot.Entry good = verifier.snapshot().entries().get(0);
    byte[] otherFingerprint = good.fingerprint();
    otherFingerprint[0] ^= 1;
    byte[] otherHash = good.bundleHash();
    otherHash[0] ^= 1;
    byte[] wire = good.signedBundle();
    List<BundleCacheSnapshot.Entry> mismatches =
        List.of(
            new BundleCacheSnapshot.Entry(
                otherFingerprint, 5, good.bundleHash(), good.keepUntil(), wire),
            new BundleCacheSnapshot.Entry(
                good.fingerprint(), 6, good.bundleHash(), good.keepUntil(), wire),
            new BundleCacheSnapshot.Entry(good.fingerprint(), 5, otherHash, good.keepUntil(), wire),
            new BundleCacheSnapshot.Entry(
                good.fingerprint(), 5, good.bundleHash(), NOT_AFTER - 1, wire));

    for (BundleCacheSnapshot.Entry mismatch : mismatches) {
      limits(8, 8, 8);
      verifier.restore(new BundleCacheSnapshot(List.of(mismatch)));

      assertThat(verifier.snapshot().entries()).hasSize(1);
      assertThat(verifier.snapshot().entries().get(0).signedBundle()).isNull();
    }
  }

  @Test
  void restoreLeavesAKnownIdentityAsItIs() throws Exception {
    Identity a = new Identity(1);
    verifier.verify(a.bundle(5));
    BundleCacheSnapshot older = verifier.snapshot();
    byte[] newer = a.bundle(6);
    verifier.verify(newer);

    verifier.restore(older);

    assertThat(verifier.find(a.fingerprint()).orElseThrow().signedBundle()).isEqualTo(newer);
    assertRejected(a.bundle(5), Reason.SEQ_NOT_HIGHER, 0);
  }

  @Test
  void restoreKeepsToTheLimits() throws Exception {
    Identity a = new Identity(1);
    Identity b = new Identity(2);
    Identity c = new Identity(3);
    verifier.verify(a.bundle(5));
    verifier.verify(b.bundle(5));
    verifier.verify(c.bundle(5));
    BundleCacheSnapshot snapshot = verifier.snapshot();

    limits(1, 1, 8);
    verifier.restore(snapshot);
    // no more bundles are verified than the cache can hold
    assertThat(counting.verified).containsExactly(ED25519, ML_DSA, SLH_DSA);

    assertThat(verifier.snapshot().entries())
        .hasSize(2)
        .extracting(entry -> entry.signedBundle() != null)
        .containsExactly(false, true);
    assertThat(verifier.find(c.fingerprint())).isPresent();
  }

  /** A bundle that arrives while the snapshot is verified does not push out a newer one. */
  @Test
  void restoreKeepsTheHigherSeqAlsoOverABundleThatArrivesMeanwhile() throws Exception {
    Identity a = new Identity(1);
    byte[] older = a.bundle(5, START + 20 * DAY);
    byte[] newer = a.bundle(6);
    verifier.verify(newer);
    BundleCacheSnapshot snapshot = verifier.snapshot();
    limits(8, 8, 8);
    counting.duringNextVerify = () -> verifyOnAnotherThread(older);

    verifier.restore(snapshot);

    assertThat(verifier.find(a.fingerprint()).orElseThrow().signedBundle()).isEqualTo(newer);
    assertThat(verifier.snapshot().entries())
        .singleElement()
        .satisfies(
            entry -> {
              assertThat(entry.seq()).isEqualTo(6);
              assertThat(entry.keepUntil()).isEqualTo(START + 20 * DAY);
            });
    assertRejected(older, Reason.SEQ_NOT_HIGHER, 0);
  }

  @Test
  void restoreTakesTheLongerRetentionAlsoFromAnOlderEntry() throws Exception {
    Identity a = new Identity(1);
    verifier.verify(a.bundle(5, START + 20 * DAY));
    BundleCacheSnapshot older = verifier.snapshot();
    limits(8, 8, 8);
    byte[] newer = a.bundle(6);
    verifier.verify(newer);

    verifier.restore(older);

    assertThat(verifier.find(a.fingerprint()).orElseThrow().signedBundle()).isEqualTo(newer);
    assertThat(verifier.snapshot().entries().get(0).seq()).isEqualTo(6);
    assertThat(verifier.snapshot().entries().get(0).keepUntil()).isEqualTo(START + 20 * DAY);
  }

  /** A higher seq without usable bytes still drops the older cached bundle, also a tombstone. */
  @Test
  void restoreOfAHigherSeqWithoutBytesDropsTheOlderBundle() throws Exception {
    Identity a = new Identity(1);
    Identity b = new Identity(2);
    limits(1, 8, 8);
    verifier.verify(a.bundle(6));
    verifier.verify(b.bundle(6));
    List<BundleCacheSnapshot.Entry> withoutBytes =
        verifier.snapshot().entries().stream()
            .map(
                e ->
                    new BundleCacheSnapshot.Entry(
                        e.fingerprint(), e.seq(), e.bundleHash(), e.keepUntil(), null))
            .toList();
    limits(1, 8, 8);
    verifier.verify(a.bundle(5));
    verifier.verify(b.bundle(5));

    verifier.restore(new BundleCacheSnapshot(withoutBytes));

    assertThat(verifier.sizes()).isEqualTo(new BundleVerifier.Sizes(2, 0, 2, 0));
    assertRejected(a.bundle(5), Reason.SEQ_NOT_HIGHER, 0);
    assertRejected(b.bundle(5), Reason.SEQ_NOT_HIGHER, 0);
  }

  @Test
  void restoreEvictsWhenTheCacheIsAlreadyFull() throws Exception {
    Identity a = new Identity(1);
    Identity b = new Identity(2);
    verifier.verify(a.bundle(5));
    BundleCacheSnapshot snapshot = verifier.snapshot();
    limits(1, 8, 8);
    verifier.verify(b.bundle(5));

    verifier.restore(snapshot);

    assertThat(verifier.sizes()).isEqualTo(new BundleVerifier.Sizes(2, 1, 1, 0));
  }

  @Test
  void restoreKeepsNoUnsignedFields() throws Exception {
    Identity a = new Identity(1);
    byte[] wire = a.bundle(5);
    verifier.verify(wire);
    BundleCacheSnapshot.Entry entry = verifier.snapshot().entries().get(0);
    UnknownFieldSet extra =
        UnknownFieldSet.newBuilder()
            .addField(
                99,
                UnknownFieldSet.Field.newBuilder()
                    .addLengthDelimited(ByteString.copyFromUtf8("unsigned"))
                    .build())
            .build();
    byte[] padded =
        SignedKeyBundle.parseFrom(wire).toBuilder().setUnknownFields(extra).build().toByteArray();
    assertThat(padded).isNotEqualTo(wire);
    limits(8, 8, 8);

    verifier.restore(
        new BundleCacheSnapshot(
            List.of(
                new BundleCacheSnapshot.Entry(
                    entry.fingerprint(),
                    entry.seq(),
                    entry.bundleHash(),
                    entry.keepUntil(),
                    padded))));

    assertThat(verifier.find(a.fingerprint()).orElseThrow().signedBundle()).isEqualTo(wire);
  }

  @Test
  void restoreVerifiesOutsideTheMonitor() throws Exception {
    Identity a = new Identity(1);
    verifier.verify(a.bundle(5));
    BundleCacheSnapshot snapshot = verifier.snapshot();
    limits(8, 8, 8);
    counting.duringNextVerify = () -> onAnotherThread(() -> verifier.find(a.fingerprint()));
    counting.verified.clear();

    verifier.restore(snapshot);

    assertThat(counting.verified).containsExactly(ED25519, ML_DSA, SLH_DSA);
  }

  @Test
  void restoreChecksTheProofOfWorkBeforeTheSignatures() throws Exception {
    Identity a = new Identity(1);
    byte[] content = a.content(5, NOT_AFTER);
    byte[] noWork = withoutWork(a);
    byte[] changed = edited(content, b -> b.setPowNonce(ByteString.copyFrom(noWork)));
    byte[] wire = a.sign(changed);
    byte[] hash = counting.registry.fixedPurposeDigest("negativeCache").orElseThrow().hash(changed);
    counting.verified.clear();

    verifier.restore(
        new BundleCacheSnapshot(
            List.of(
                new BundleCacheSnapshot.Entry(a.fingerprint().bytes(), 5, hash, NOT_AFTER, wire))));

    assertThat(counting.verified).isEmpty();
    assertThat(verifier.find(a.fingerprint())).isEmpty();
    assertThat(verifier.snapshot().entries())
        .singleElement()
        .satisfies(entry -> assertThat(entry.signedBundle()).isNull());

    // the tombstone knows these bytes, which does not spare them the proof of work
    assertRejected(wire, Reason.PROOF_OF_WORK, 0);
    assertThat(verifier.find(a.fingerprint())).isEmpty();
  }

  /** A nonce that is not a proof of work for this identity. */
  private byte[] withoutWork(Identity identity) {
    byte[] nonce = identity.nonce.clone();
    do {
      nonce[0]++;
    } while (ProofOfWork.satisfies(counting.registry, identity.fingerprint(), nonce));
    return nonce;
  }

  /** The real registry and algorithms; the one test that signs with SLH-DSA. */
  @Test
  void aBundleOfTheShippedAlgorithms() throws Exception {
    SuiteRegistry real = Protocol24Suites.registry();
    Identity a = new Identity(real, 9);
    byte[] content =
        BundleContent.encode(
                real, a.anchor, a.nonce, 1, NOT_AFTER, SIG_KEYS, List.of(HOP_KEY), SUITES)
            .bytes();
    byte[] wire = a.sign(content);
    BundleVerifier shipped = new BundleVerifier(real, () -> now, ids -> true);

    assertThat(wire.length).isBetween(38_000, 42_000);
    assertThatThrownBy(() -> shipped.verify(corrupted(wire, 2)))
        .isInstanceOfSatisfying(
            BundleException.class, e -> assertThat(e.reason()).isEqualTo(Reason.ANCHOR_SIGNATURE));
    assertThat(shipped.verify(wire).signedBundle()).isEqualTo(wire);
    assertThat(shipped.find(a.fingerprint())).isPresent();
  }

  private void verifyOnAnotherThread(byte[] wire) {
    List<Exception> failure = new ArrayList<>();
    onAnotherThread(
        () -> {
          try {
            verifier.verify(wire);
          } catch (BundleException e) {
            failure.add(e);
          }
        });
    assertThat(failure).isEmpty();
  }

  private static void onAnotherThread(Runnable task) {
    Thread thread = new Thread(task);
    thread.start();
    try {
      // would time out if the task waited for a monitor that the caller holds
      thread.join(10_000);
    } catch (InterruptedException e) {
      throw new IllegalStateException(e);
    }
    assertThat(thread.isAlive()).isFalse();
  }

  /** The number of signature verifications an accepted bundle took. */
  private int accepted(byte[] wire) throws BundleException {
    int before = counting.verified.size();
    verifier.verify(wire);
    return counting.verified.size() - before;
  }

  private void assertRejected(byte[] wire, Reason reason, int verifications) {
    int before = counting.verified.size();
    assertThatThrownBy(() -> verifier.verify(wire))
        .isInstanceOfSatisfying(
            BundleException.class, e -> assertThat(e.reason()).isEqualTo(reason));
    assertThat(counting.verified.size() - before).as("verifications").isEqualTo(verifications);
  }

  private static byte[] edited(byte[] content, Consumer<KeyBundle.Builder> edit) throws Exception {
    KeyBundle.Builder builder = KeyBundle.parseFrom(content).toBuilder();
    edit.accept(builder);
    return builder.build().toByteArray();
  }

  private static List<SignatureBlock.Entry> entries(byte[] wire) throws Exception {
    return CryptoProtoCodec.fromProto(SignedKeyBundle.parseFrom(wire).getAnchorSigs()).entries();
  }

  private static byte[] withSignatures(byte[] wire, List<SignatureBlock.Entry> entries)
      throws Exception {
    return SignedBundle.encode(
        Protocol24Suites.registry(),
        SignedKeyBundle.parseFrom(wire).getBundle().toByteArray(),
        new SignatureBlock(entries));
  }

  private static byte[] corrupted(byte[] wire, int member) throws Exception {
    List<SignatureBlock.Entry> entries = new ArrayList<>(entries(wire));
    byte[] signature = entries.get(member).signature();
    signature[0] ^= 1;
    entries.set(member, new SignatureBlock.Entry(entries.get(member).algId(), signature));
    return withSignatures(wire, entries);
  }

  private static UnknownFieldSet unknownField(int value) {
    return UnknownFieldSet.newBuilder()
        .addField(15, UnknownFieldSet.Field.newBuilder().addVarint(value).build())
        .build();
  }

  private static byte[] unknownFieldBytes(int value) {
    return KeyBundle.newBuilder().setUnknownFields(unknownField(value)).build().toByteArray();
  }

  private static byte[] concat(byte[] head, byte[] tail) {
    byte[] both = Arrays.copyOf(head, head.length + tail.length);
    System.arraycopy(tail, 0, both, head.length, tail.length);
    return both;
  }

  private static byte[] withUnknownField(byte[] wire, int value) throws Exception {
    return SignedKeyBundle.parseFrom(wire).toBuilder()
        .setUnknownFields(unknownField(value))
        .build()
        .toByteArray();
  }

  private static byte[] withPadding(byte[] wire, int length) throws Exception {
    var field =
        UnknownFieldSet.Field.newBuilder()
            .addLengthDelimited(ByteString.copyFrom(new byte[length]))
            .build();
    return SignedKeyBundle.parseFrom(wire).toBuilder()
        .setUnknownFields(UnknownFieldSet.newBuilder().addField(15, field).build())
        .build()
        .toByteArray();
  }

  /** {@code anchor_sigs} given as two fields, which protobuf merges. */
  private static byte[] splitSignatures(byte[] wire) throws Exception {
    SignedKeyBundle message = SignedKeyBundle.parseFrom(wire);
    var sigs = message.getAnchorSigs();
    byte[] head =
        message.toBuilder()
            .setAnchorSigs(sigs.toBuilder().clearSigs().addSigs(sigs.getSigs(0)))
            .build()
            .toByteArray();
    byte[] tail =
        SignedKeyBundle.newBuilder()
            .setAnchorSigs(sigs.toBuilder().removeSigs(0))
            .build()
            .toByteArray();
    return concat(head, tail);
  }

  /** A stored entry may name the hash of a bundle with another seq: the higher one stays. */
  @Test
  void aKnownHashDoesNotLowerTheSeqOfARestoredEntry() throws Exception {
    Identity a = new Identity(1);
    byte[] wire = a.bundle(5);
    verifier.verify(wire);
    BundleCacheSnapshot.Entry good = verifier.snapshot().entries().get(0);
    for (byte[] stored : new byte[][] {null, good.signedBundle()}) {
      limits(8, 8, 8);
      verifier.restore(
          new BundleCacheSnapshot(
              List.of(
                  good,
                  new BundleCacheSnapshot.Entry(
                      good.fingerprint(), 9, good.bundleHash(), good.keepUntil(), stored))));

      assertRejected(wire, Reason.SEQ_NOT_HIGHER, 0);

      assertThat(verifier.snapshot().entries())
          .singleElement()
          .satisfies(entry -> assertThat(entry.seq()).isEqualTo(9));
    }
  }

  @Test
  void theChangeCountRisesWithWhatIsTakenInOnly() throws Exception {
    Identity a = new Identity(1);
    assertThat(verifier.changeCount()).isZero();
    verifier.verify(a.bundle(5));
    long changes = verifier.changeCount();
    assertThat(changes).isPositive();

    verifier.verify(a.bundle(5));
    verifier.find(a.fingerprint());
    assertRejected(a.bundle(4), Reason.SEQ_NOT_HIGHER, 0);
    assertThat(verifier.changeCount()).isEqualTo(changes);

    verifier.verify(a.bundle(6));
    assertThat(verifier.changeCount()).isGreaterThan(changes);
  }

  @Test
  void aSignatureOfTheIdentityNeedsItsKeysItsMessageAndAnAcceptedSet() throws Exception {
    VerifiedBundle bundle = verifier.verify(new Identity(1).bundle(5));
    SignatureSet set =
        counting.registry.signatureSetOf(SIG_KEYS.stream().map(PublicKey::algId).toList()).get();
    Map<AlgId, PrivateKey> keys = new LinkedHashMap<>();
    for (SignatureSet.Member member : set.members()) {
      byte[] seed = new byte[member.signer().seedLength()];
      Arrays.fill(seed, (byte) 2);
      keys.put(member.algId(), member.signer().deriveKeyPair(seed, new byte[0]).privateKey());
    }
    byte[] context = {1};
    SignatureBlock block = set.sign(keys, context, new byte[] {2});

    assertThat(verifier.verifySignature(bundle, context, new byte[] {2}, block)).isTrue();
    assertThat(verifier.verifySignature(bundle, context, new byte[] {3}, block)).isFalse();
    assertThat(verifier.acceptsSignatureSet(bundle)).isTrue();
    policyAccepts = false;
    assertThat(verifier.acceptsSignatureSet(bundle)).isFalse();
  }

  @Test
  void thePolicyForAnySetAcceptsABundle() throws Exception {
    BundleVerifier open = new BundleVerifier(counting.registry, () -> now, SigSetPolicy.any());

    assertThat(open.verify(new Identity(1).bundle(5)).content().seq()).isEqualTo(5);
  }

  @Test
  void restoreDropsAMalformedEntryAndTheBytesOfAnExpiredBundle() throws Exception {
    verifier.verify(new Identity(1).bundle(5));
    BundleCacheSnapshot.Entry good = verifier.snapshot().entries().get(0);
    byte[] shortHash = Arrays.copyOf(good.bundleHash(), good.bundleHash().length - 1);
    for (BundleCacheSnapshot.Entry malformed :
        List.of(
            new BundleCacheSnapshot.Entry(
                good.fingerprint(), 0, good.bundleHash(), NOT_AFTER, null),
            new BundleCacheSnapshot.Entry(good.fingerprint(), 5, shortHash, NOT_AFTER, null))) {
      limits(8, 8, 8);
      verifier.restore(new BundleCacheSnapshot(List.of(malformed)));
      assertThat(verifier.snapshot().entries()).isEmpty();
      assertThat(verifier.changeCount()).isZero();
    }

    limits(8, 8, 8);
    now = NOT_AFTER;
    verifier.restore(
        new BundleCacheSnapshot(
            List.of(
                new BundleCacheSnapshot.Entry(
                    good.fingerprint(),
                    5,
                    good.bundleHash(),
                    NOT_AFTER + DAY,
                    good.signedBundle()))));

    assertThat(verifier.snapshot().entries()).hasSize(1);
    assertThat(verifier.snapshot().entries().get(0).signedBundle()).isNull();
    assertThat(verifier.changeCount()).isPositive();
  }
}
