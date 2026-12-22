package im.redpanda.crypto.identity;

import static im.redpanda.crypto.identity.TestIdentity.HOP_KEY;
import static im.redpanda.crypto.identity.TestIdentity.SIG_KEYS;
import static im.redpanda.crypto.identity.TestIdentity.SUITES;
import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.SignatureBlock;
import im.redpanda.crypto.suite.BundleLimits;
import im.redpanda.crypto.suite.Protocol24Suites;
import im.redpanda.crypto.suite.SignatureSet;
import java.nio.charset.StandardCharsets;
import java.security.InvalidKeyException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import org.junit.jupiter.api.Test;

/**
 * Random deliveries with small stores, a jumping clock, a changing policy and now and then a
 * restart from a snapshot. After every step the three stores must fit each other and their bounds,
 * and no older {@code seq} of an identity that is still known may be accepted.
 */
class BundleVerifierRandomTest {

  private static final long HOUR = 60 * 60;
  private static final long DAY = 24 * HOUR;
  private static final long START = 1_800_000_000L;
  private static final int CACHE = 2;
  private static final int NEGATIVE = 3;
  private static final int STEPS = 1_500;

  /** What was accepted last from an identity and until when it must be remembered. */
  private record Accepted(long seq, long until, String content) {}

  private record Identity(
      IdentityAnchor anchor, byte[] nonce, Map<AlgId, PrivateKey> privateKeys) {}

  private long now = START;
  private boolean policyAccepts = true;

  private final CountingRegistry counting = new CountingRegistry(limits(NEGATIVE, NEGATIVE));
  private final Map<String, byte[]> signed = new HashMap<>();

  private static BundleLimits limits(int tombstones, int negative) {
    BundleLimits real = Protocol24Suites.registry().bundleLimits();
    return new BundleLimits(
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
        CACHE,
        tombstones,
        negative,
        real.negativeCacheSeconds());
  }

  /** No tombstone is ever pushed out: every identity is known for its whole retention. */
  @Test
  void noOlderSeqWithinTheRetention() throws Exception {
    run(1, 6, 6, true);
  }

  /** More identities than the stores hold: only the cached ones are certainly known. */
  @Test
  void theStoresStayConsistentWhenTheyOverflow() throws Exception {
    run(2, 8, 3, false);
  }

  private void run(long seed, int identityCount, int tombstones, boolean nothingForgotten)
      throws Exception {
    Random random = new Random(seed);
    CountingRegistry small = new CountingRegistry(limits(tombstones, NEGATIVE));
    BundleVerifier verifier = new BundleVerifier(small.registry, () -> now, ids -> policyAccepts);
    List<Identity> identities = new ArrayList<>();
    for (int number = 1; number <= identityCount; number++) {
      identities.add(identity(number));
    }
    Map<Fingerprint, Accepted> model = new HashMap<>();
    int acceptances = 0;
    int knownOlder = 0;

    for (int step = 0; step < STEPS; step++) {
      int chance = random.nextInt(100);
      if (chance < 4) {
        now += DAY + random.nextInt(3) * DAY;
      } else if (chance < 20) {
        now += HOUR;
      } else if (chance < 22) {
        now -= HOUR;
      }
      policyAccepts = random.nextInt(20) != 0;
      // once its retention has passed an identity may be forgotten, also if the clock goes back
      model.values().removeIf(accepted -> now >= accepted.until());
      if (random.nextInt(50) == 0) {
        BundleCacheSnapshot snapshot = verifier.snapshot();
        verifier = new BundleVerifier(small.registry, () -> now, ids -> policyAccepts);
        verifier.restore(snapshot);
      }

      Identity identity = identities.get(random.nextInt(identities.size()));
      Fingerprint fingerprint = identity.anchor().fingerprint();
      Accepted previous = model.get(fingerprint);
      boolean cached = verifier.find(fingerprint).isPresent();
      long base = previous == null ? 3 : previous.seq();
      long seq = Math.max(1, base + random.nextInt(4) - 2);
      // few distinct values, so that tombstones share them
      long notAfter = START + ((now - START) / DAY + 1 + 3 * random.nextInt(4)) * DAY;
      byte[] wire = wire(identity, seq, notAfter);
      if (random.nextInt(8) == 0) {
        wire = corrupted(wire);
      }
      try {
        VerifiedBundle verified = verifier.verify(wire);
        acceptances++;
        long gotSeq = verified.content().seq();
        long gotNotAfter = verified.content().notAfter();
        String content = Arrays.toString(verified.content().bytes());
        assertThat(gotSeq).as("step %d", step).isEqualTo(seq);
        if (previous != null && (nothingForgotten || cached)) {
          if (!content.equals(previous.content())) {
            assertThat(gotSeq).as("step %d", step).isGreaterThan(previous.seq());
          }
        }
        long until = previous == null ? gotNotAfter : Math.max(previous.until(), gotNotAfter);
        model.put(fingerprint, new Accepted(gotSeq, until, content));
      } catch (BundleException e) {
        if (e.reason() == BundleException.Reason.SEQ_NOT_HIGHER) {
          knownOlder++;
        }
      }
      if (random.nextInt(4) == 0) {
        verifier.find(identities.get(random.nextInt(identities.size())).anchor().fingerprint());
      }

      BundleVerifier.Sizes sizes = verifier.sizes();
      assertThat(sizes.known())
          .as("step %d: every known identity is cached or a tombstone, %s", step, sizes)
          .isEqualTo(sizes.cached() + sizes.tombstones());
      assertThat(sizes.cached()).isLessThanOrEqualTo(CACHE);
      assertThat(sizes.tombstones()).isLessThanOrEqualTo(tombstones);
      assertThat(sizes.negative()).isLessThanOrEqualTo(NEGATIVE);
    }
    // the run reaches both outcomes often
    assertThat(acceptances).isGreaterThan(STEPS / 10);
    assertThat(knownOlder).isGreaterThan(STEPS / 10);
  }

  private Identity identity(int number) {
    Map<AlgId, PrivateKey> privateKeys = new LinkedHashMap<>();
    List<PublicKey> publicKeys = new ArrayList<>();
    for (SignatureSet.Member member :
        counting.registry.anchorSet("anchor-node-v1").orElseThrow().members()) {
      byte[] seed = new byte[member.signer().seedLength()];
      Arrays.fill(seed, (byte) number);
      var pair = member.signer().deriveKeyPair(seed, new byte[0]);
      privateKeys.put(member.algId(), pair.privateKey());
      publicKeys.add(pair.publicKey());
    }
    IdentityAnchor anchor = IdentityAnchor.of(counting.registry, publicKeys);
    return new Identity(
        anchor, ProofOfWork.search(counting.registry, anchor.fingerprint()), privateKeys);
  }

  private byte[] wire(Identity identity, long seq, long notAfter) {
    return signed.computeIfAbsent(
        identity.anchor().fingerprint() + " " + seq + " " + notAfter,
        key -> {
          byte[] content =
              BundleContent.encode(
                      counting.registry,
                      identity.anchor(),
                      identity.nonce(),
                      seq,
                      notAfter,
                      SIG_KEYS,
                      List.of(HOP_KEY),
                      SUITES)
                  .bytes();
          try {
            return SignedBundle.encode(
                counting.registry,
                content,
                identity
                    .anchor()
                    .signatureSet()
                    .sign(
                        identity.privateKeys(),
                        "key bundle".getBytes(StandardCharsets.US_ASCII),
                        content));
          } catch (InvalidKeyException e) {
            throw new IllegalStateException(e);
          }
        });
  }

  /** The first signature, the cheapest to reject, broken. */
  private byte[] corrupted(byte[] wire) throws BundleException {
    SignedBundle parts = SignedBundle.decode(counting.registry, wire);
    List<SignatureBlock.Entry> entries = new ArrayList<>(parts.anchorSigs().entries());
    byte[] signature = entries.get(0).signature();
    signature[0] ^= 1;
    entries.set(0, new SignatureBlock.Entry(entries.get(0).algId(), signature));
    return SignedBundle.encode(counting.registry, parts.bundle(), new SignatureBlock(entries));
  }
}
