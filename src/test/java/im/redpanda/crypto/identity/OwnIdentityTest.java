package im.redpanda.crypto.identity;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.gson.Gson;
import com.google.gson.JsonParser;
import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.SuiteId;
import im.redpanda.crypto.suite.BundleLimits;
import im.redpanda.crypto.suite.OnionSuite;
import im.redpanda.crypto.suite.Protocol23Suites;
import im.redpanda.crypto.suite.Protocol24Suites;
import im.redpanda.crypto.suite.SignatureSet;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.InvalidKeyException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class OwnIdentityTest {

  private static final long DAY = 24 * 60 * 60;
  private static final long START = 1_800_000_000L;

  /** "rp-sig-v1", the context "key bundle" and three algorithm ids precede the bundle bytes. */
  private static final int SIGNED_PREFIX = 9 + 1 + 10 + 2 + 3 * 2;

  private final BundleLimits limits = Protocol24Suites.registry().bundleLimits();
  private final CountingRegistry counting = new CountingRegistry(limits);
  private final MemoryStore store = new MemoryStore();
  private long now = START;

  /** A store that can fail at its n-th save, before or after it has kept the state. */
  private static final class MemoryStore implements IdentityStore {
    final List<IdentityState> saved = new ArrayList<>();
    IdentityState state;
    int failAtSave;
    boolean keepWhenFailing;
    boolean unreadable;
    int loads;
    Runnable duringNextSave;
    private int saves;

    @Override
    public Optional<IdentityState> load() throws StoreException {
      loads++;
      if (unreadable) {
        throw new StoreException("unreadable");
      }
      return Optional.ofNullable(state);
    }

    @Override
    public void save(IdentityState next) throws StoreException {
      Runnable hook = duringNextSave;
      duringNextSave = null;
      if (hook != null) {
        hook.run();
      }
      boolean fail = ++saves == failAtSave;
      if (!fail || keepWhenFailing) {
        state = next;
        saved.add(next);
      }
      if (fail) {
        throw new StoreException("disk full");
      }
    }

    void failAtNextSave(int nth, boolean keep) {
      failAtSave = saves + nth;
      keepWhenFailing = keep;
    }
  }

  private OwnIdentity identity() {
    return identity(store);
  }

  private OwnIdentity identity(IdentityStore from) {
    return new OwnIdentity(
        counting.registry,
        counting.registry.anchorSet("anchor-node-v1").orElseThrow(),
        Protocol24Suites.nodeOperationalSet(),
        () -> now,
        from);
  }

  private BundleVerifier receiver() {
    return new BundleVerifier(counting.registry, () -> now, ids -> true);
  }

  private static BundleContent content(OwnIdentity identity) {
    return identity.current().orElseThrow().content();
  }

  /** No identity ever had one {@code seq} signed for two different bundles. */
  private void assertNoSeqSignedTwice() throws BundleException {
    Map<String, byte[]> bySeq = new HashMap<>();
    for (byte[] message : counting.signedByFake) {
      byte[] bundle = Arrays.copyOfRange(message, SIGNED_PREFIX, message.length);
      BundleContent content = BundleContent.decode(counting.registry, bundle);
      String identityAndSeq = content.anchor().fingerprint() + "/" + content.seq();
      byte[] before = bySeq.put(identityAndSeq, bundle);
      if (before != null) {
        assertThat(bundle).isEqualTo(before);
      }
    }
  }

  @Test
  void aNewNodeStoresItsKeysThenTheSeqThenTheBundle() throws Exception {
    OwnIdentity identity = identity();
    assertThat(identity.current()).isEmpty();

    assertThat(identity.refresh()).isPresent();

    assertThat(store.saved).hasSize(3);
    assertThat(store.saved.get(0).seq()).isZero();
    assertThat(store.saved.get(0).signedBundle()).isNull();
    assertThat(store.saved.get(1).seq()).isEqualTo(START);
    assertThat(store.saved.get(1).signedBundle()).isNull();
    VerifiedBundle current = identity.current().orElseThrow();
    assertThat(current.signedBundle()).isEqualTo(store.state.signedBundle());
    assertThat(receiver().verify(current.signedBundle()).fingerprint())
        .isEqualTo(current.fingerprint());
    BundleContent content = current.content();
    assertThat(content.seq()).isEqualTo(START);
    assertThat(content.notAfter()).isEqualTo(START + 30 * DAY);
    assertThat(content.suites()).containsExactly(Protocol23Suites.onion().id());
    assertThat(content.kemKeys()).hasSize(1);
    assertThat(content.kemKeys().get(0).algId())
        .isEqualTo(Protocol23Suites.onion().keyAgreement().algId());
    assertThat(content.sigKeys())
        .extracting(key -> key.algId())
        .isEqualTo(Protocol24Suites.nodeOperationalSet().algIds());
    assertThat(identity.refresh()).isEmpty();
    assertThat(store.saved).hasSize(3);
  }

  @Test
  void aCrashAtAnySaveOfTheFirstRunLeavesAUsableIdentity() throws Exception {
    for (boolean kept : new boolean[] {false, true}) {
      for (int crash = 1; crash <= 3; crash++) {
        MemoryStore disk = new MemoryStore();
        disk.failAtNextSave(crash, kept);
        OwnIdentity crashing = identity(disk);
        int signatures = counting.signedByFake.size();
        assertThatThrownBy(crashing::refresh).isInstanceOf(StoreException.class);
        assertThat(crashing.current()).isEmpty();
        // the third save is the only one after a signature
        assertThat(counting.signedByFake).hasSize(signatures + (crash == 3 ? 1 : 0));

        now += 5;
        OwnIdentity restarted = identity(disk);
        restarted.refresh();

        receiver().verify(restarted.current().orElseThrow().signedBundle());
        assertThat(content(restarted).seq()).isEqualTo(disk.state.seq());
      }
    }
    assertNoSeqSignedTwice();
  }

  @Test
  void aCrashAtAnySaveOfARenewalKeepsThePreviousBundleAndRisesAfterwards() throws Exception {
    for (boolean kept : new boolean[] {false, true}) {
      for (int crash = 1; crash <= 2; crash++) {
        now = START;
        MemoryStore disk = new MemoryStore();
        OwnIdentity identity = identity(disk);
        identity.refresh();
        byte[] first = identity.current().orElseThrow().signedBundle();
        now = START + 16 * DAY;
        disk.failAtNextSave(crash, kept);
        int signatures = counting.signedByFake.size();

        assertThatThrownBy(identity::refresh).isInstanceOf(StoreException.class);
        assertThat(identity.current().orElseThrow().signedBundle()).isEqualTo(first);
        // the first save is the seq: without it nothing is signed
        assertThat(counting.signedByFake).hasSize(signatures + (crash == 2 ? 1 : 0));

        now += 5;
        OwnIdentity restarted = identity(disk);
        restarted.refresh();
        BundleVerifier receiver = receiver();
        receiver.verify(first);
        VerifiedBundle latest = receiver.verify(restarted.current().orElseThrow().signedBundle());
        assertThat(latest.content().seq()).isGreaterThan(START);

        // the running instance that saw the failure also recovers
        identity.refresh();
        assertThat(content(identity).seq()).isGreaterThan(START);
      }
    }
  }

  @Test
  void noSeqIsSignedTwiceWhenASaveFailsAndTheSameInstanceRetries() throws Exception {
    OwnIdentity identity = identity();
    identity.refresh();
    now = START + 16 * DAY;
    // the bundle is signed, but storing it fails; the clock does not move for the retry
    store.failAtNextSave(2, false);
    assertThatThrownBy(identity::refresh).isInstanceOf(StoreException.class);

    identity.refresh();

    assertThat(content(identity).seq()).isEqualTo(now + 1);
    assertNoSeqSignedTwice();
  }

  /** With the stored seq ahead of the clock, only the store tells a later run what was used. */
  @Test
  void aSeqIsStoredBeforeItIsSignedAlsoWhileTheClockLags() throws Exception {
    identity().refresh();
    now = START - 10 * DAY;
    store.failAtNextSave(1, false);
    int signatures = counting.signedByFake.size();
    assertThatThrownBy(identity()::refresh).isInstanceOf(StoreException.class);
    assertThat(counting.signedByFake).hasSize(signatures);

    now += 5;
    identity().refresh();

    assertNoSeqSignedTwice();
  }

  @Test
  void aClockThatWentBackStillRaisesTheSeq() throws Exception {
    identity().refresh();
    now = START - 10 * DAY;

    // beyond what receivers accept now, so it is signed again
    OwnIdentity restarted = identity();
    restarted.refresh();

    assertThat(content(restarted).seq()).isEqualTo(START + 1);
    receiver().verify(restarted.current().orElseThrow().signedBundle());
    assertNoSeqSignedTwice();
  }

  @Test
  void twoRenewalsInTheSameSecondRaiseTheSeqByOne() throws Exception {
    identity().refresh();
    store.state = store.state.withSignedBundle(null);

    OwnIdentity restarted = identity();
    restarted.refresh();

    assertThat(content(restarted).seq()).isEqualTo(START + 1);
    assertNoSeqSignedTwice();
  }

  @Test
  void aRestoredOldCopyRisesAboveWhatItHasForgotten() throws Exception {
    OwnIdentity identity = identity();
    identity.refresh();
    IdentityState backup = store.state;
    now = START + 16 * DAY;
    identity.refresh();
    BundleVerifier receiver = receiver();
    receiver.verify(identity.current().orElseThrow().signedBundle());

    store.state = backup;
    now = START + 17 * DAY;
    OwnIdentity restored = identity();
    restored.refresh();

    assertThat(content(restored).seq()).isEqualTo(now);
    receiver.verify(restored.current().orElseThrow().signedBundle());
  }

  @Test
  void theNextSeqNeverOverflows() {
    assertThat(OwnIdentity.nextSeq(0, 0)).isEqualTo(1);
    assertThat(OwnIdentity.nextSeq(10, 5)).isEqualTo(11);
    assertThat(OwnIdentity.nextSeq(5, 10)).isEqualTo(10);
    assertThat(OwnIdentity.nextSeq(Long.MAX_VALUE - 1, 10)).isEqualTo(Long.MAX_VALUE);
    assertThatThrownBy(() -> OwnIdentity.nextSeq(Long.MAX_VALUE, 10))
        .isInstanceOf(IllegalStateException.class);
  }

  @Test
  void theBundleIsRenewedAtTheThresholdWithANewHopKey() throws Exception {
    OwnIdentity identity = identity();
    identity.refresh();
    BundleContent first = content(identity);

    now = START + 15 * DAY - 1;
    assertThat(identity.refresh()).isEmpty();
    now = START + 15 * DAY;
    assertThat(identity.refresh()).isPresent();

    BundleContent second = content(identity);
    assertThat(second.seq()).isEqualTo(now);
    assertThat(second.notAfter()).isEqualTo(now + 30 * DAY);
    assertThat(second.anchor().fingerprint()).isEqualTo(first.anchor().fingerprint());
    assertThat(second.sigKeys()).isEqualTo(first.sigKeys());
    assertThat(second.kemKeys()).hasSize(1).isNotEqualTo(first.kemKeys());
  }

  private static final OnionSuite ONION = Protocol23Suites.onion();

  /** The public halves of the offered hop keys, in order. */
  private static List<PublicKey> hopKeys(OwnIdentity identity) throws InvalidKeyException {
    List<PublicKey> keys = new ArrayList<>();
    for (PrivateKey key : identity.hopKeys(ONION)) {
      keys.add(ONION.keyAgreement().keyPairFromPrivate(key.bytes()).publicKey());
    }
    return keys;
  }

  private static PublicKey hopKey(OwnIdentity identity) {
    return content(identity).kemKeys().get(0);
  }

  @Test
  void aReplacedHopKeyStillGivesTheSameSharedSecret() throws Exception {
    OwnIdentity identity = identity();
    assertThat(identity.hopKeys(ONION)).isEmpty();
    identity.refresh();
    PublicKey first = hopKey(identity);
    KeyPair sender = ONION.keyAgreement().generateKeyPair();
    byte[] secret = ONION.keyAgreement().agree(sender.privateKey(), first);

    now = START + 15 * DAY;
    identity.refresh();

    PublicKey second = hopKey(identity);
    assertThat(second).isNotEqualTo(first);
    assertThat(hopKeys(identity)).containsExactly(second, first);
    assertThat(ONION.keyAgreement().agree(identity.hopKeys(ONION).get(1), sender.publicKey()))
        .isEqualTo(secret);
  }

  @Test
  void aReplacedHopKeyIsKeptUntilItsBundleExpiredPlusTheReturnPathLifetime() throws Exception {
    OwnIdentity identity = identity();
    identity.refresh();
    PublicKey first = hopKey(identity);
    now = START + 15 * DAY;
    identity.refresh();
    PublicKey second = hopKey(identity);
    long keepUntil = START + 30 * DAY + DAY;

    now = keepUntil;
    assertThat(hopKeys(identity)).containsExactly(second, first);
    OwnIdentity restarted = identity();
    restarted.refresh();
    // by now the second bundle is of age as well
    assertThat(hopKeys(restarted)).containsExactly(hopKey(restarted), second, first);

    now = keepUntil + 1;
    assertThat(hopKeys(identity)).containsExactly(second);
    assertThat(hopKeys(restarted)).containsExactly(hopKey(restarted), second);
    restarted.refresh();
    assertThat(store.state.retiredKemKeys()).hasSize(1);
  }

  @Test
  void expiredHopKeysAreDroppedByARefreshWithNothingElseDue() throws Exception {
    OwnIdentity identity = identity();
    identity.refresh();
    now = START + 28 * DAY;
    identity.refresh();
    // the old key is no longer needed, the new bundle is not yet of age
    now = START + 31 * DAY + 1;
    int signatures = counting.signedByFake.size();

    assertThat(identity.refresh()).isEmpty();

    assertThat(counting.signedByFake).hasSize(signatures);
    assertThat(store.state.retiredKemKeys()).isEmpty();
    assertThat(identity.hopKeys(ONION)).hasSize(1);
  }

  @Test
  void theLatestNotAfterOfAllBundlesThatCarriedAHopKeyCounts() throws Exception {
    apply(1, HYBRID);
    OwnIdentity identity = following();
    identity.refresh();
    PublicKey first = hopKey(identity);
    now = START + 10 * DAY;
    apply(2, HYBRID);
    identity.refresh();
    // the clock goes back: this bundle ends before the one it replaces
    now = START + 9 * DAY;
    apply(3, HYBRID);
    identity.refresh();
    assertThat(hopKey(identity)).isEqualTo(first);
    assertThat(store.state.retiredKemKeys()).isEmpty();

    OwnIdentity restarted = following();
    now = START + 9 * DAY + 15 * DAY;
    restarted.refresh();

    assertThat(hopKey(restarted)).isNotEqualTo(first);
    assertThat(store.state.retiredKemKeys())
        .extracting(IdentityState.RetiredKey::keepUntil)
        .containsExactly(START + 40 * DAY + DAY);
  }

  @Test
  void aStateOfAnEarlierBuildKeepsItsHopKeyAtTheNextRenewal() throws Exception {
    identity().refresh();
    IdentityState full = store.state;
    PublicKey first =
        BundleContent.decode(counting.registry, storedBundle().bundle()).kemKeys().get(0);
    store.state =
        new IdentityState(
            full.anchorKeys(),
            full.powNonce(),
            full.seq(),
            full.sigKeys(),
            full.kemKeys(),
            full.signedBundle());
    now = START + 20 * DAY;

    OwnIdentity identity = identity();
    identity.refresh();

    assertThat(hopKeys(identity)).containsExactly(hopKey(identity), first);
    assertThat(store.state.retiredKemKeys())
        .extracting(IdentityState.RetiredKey::keepUntil)
        .containsExactly(START + 30 * DAY + DAY);
  }

  @Test
  void aCrashAtAnySaveOfARotationLosesNoPublishedHopKey() throws Exception {
    for (boolean kept : new boolean[] {false, true}) {
      for (int crash = 1; crash <= 2; crash++) {
        now = START;
        MemoryStore disk = new MemoryStore();
        OwnIdentity identity = identity(disk);
        identity.refresh();
        PublicKey first = hopKey(identity);
        now = START + 15 * DAY;
        disk.failAtNextSave(crash, kept);

        assertThatThrownBy(identity::refresh).isInstanceOf(StoreException.class);

        assertThat(hopKey(identity)).isEqualTo(first);
        assertThat(hopKeys(identity)).containsExactly(first);
        OwnIdentity restarted = identity(disk);
        now += 5;
        restarted.refresh();
        assertThat(hopKeys(restarted)).containsExactly(hopKey(restarted), first);
        identity.refresh();
        assertThat(hopKeys(identity)).containsExactly(hopKey(identity), first);
      }
    }
  }

  @Test
  void attemptsThatNeverPublishLeaveNoHopKeysBehind() throws Exception {
    OwnIdentity identity = identity();
    identity.refresh();
    PublicKey first = hopKey(identity);
    byte[] stored = store.state.kemKeys().get(0);
    now = START + 15 * DAY;
    for (int attempt = 0; attempt < 5; attempt++) {
      store.failAtNextSave(2, false);
      assertThatThrownBy(identity::refresh).isInstanceOf(StoreException.class);
      assertThat(store.state.kemKeys()).containsExactly(stored);
      assertThat(store.state.retiredKemKeys()).isEmpty();
      assertThat(hopKeys(identity)).containsExactly(first);
    }

    identity.refresh();

    assertThat(store.state.retiredKemKeys()).hasSize(1);
    assertThat(hopKeys(identity)).containsExactly(hopKey(identity), first);
  }

  @Test
  void aClockThatKeepsJumpingAheadStopsTheReplacingAndDropsNothing() throws Exception {
    OwnIdentity identity = identity();
    identity.refresh();
    List<PublicKey> published = new ArrayList<>(List.of(hopKey(identity)));
    List<String> leftOut = new ArrayList<>();
    for (int jump = 0; jump < 12; jump++) {
      // of age at every turn, and nothing expires: the clock goes forth and back
      now = START + 15 * DAY;
      assertThat(identity.refresh()).isPresent();
      identity.hopKeyChangeLeftOut().ifPresent(leftOut::add);
      // nothing due
      assertThat(identity.refresh()).isEmpty();
      assertThat(identity.hopKeyChangeLeftOut()).isEmpty();
      now = START - 15 * DAY;
      identity.refresh();
      identity.hopKeyChangeLeftOut().ifPresent(leftOut::add);
      published.add(hopKey(identity));
    }

    assertThat(store.state.retiredKemKeys()).hasSize(8);
    assertThat(hopKeys(identity)).hasSize(9).containsAll(published);
    // the four renewals after the eighth change say so
    assertThat(leftOut)
        .hasSize(4)
        .containsOnly(
            "8 replaced hop keys are kept, the first until Unix time " + (START + 31 * DAY));
  }

  @Test
  void anExpiredBundleIsNotHandedOutAndIsReplaced() throws Exception {
    OwnIdentity identity = identity();
    identity.refresh();

    now = START + 30 * DAY;
    assertThat(identity.current()).isEmpty();
    OwnIdentity restarted = identity();
    assertThat(restarted.refresh()).isPresent();
    assertThat(restarted.current()).isPresent();
  }

  @Test
  void onlyABundleThatAReceiverAcceptsNowIsHandedOut() throws Exception {
    OwnIdentity identity = identity();
    identity.refresh();
    byte[] wire = identity.current().orElseThrow().signedBundle();
    long notAfter = START + 30 * DAY;

    for (long time : new long[] {notAfter - 31 * DAY, notAfter - 1}) {
      now = time;
      assertThat(identity.current()).isPresent();
      receiver().verify(wire);
    }
    for (long time : new long[] {notAfter - 31 * DAY - 1, notAfter, 0}) {
      now = time;
      assertThat(identity.current()).isEmpty();
      assertThatThrownBy(() -> receiver().verify(wire)).isInstanceOf(BundleException.class);
    }
  }

  @Test
  void aDamagedStateIsNotWrittenBack() throws Exception {
    identity().refresh();
    IdentityState full = store.state;
    byte[] wrongNonce = full.powNonce();
    wrongNonce[7]--;
    byte[] shortKey = Arrays.copyOf(full.sigKeys().get(0), 20);
    int saves = store.saved.size();
    // each lacks an operational key, which would be created and stored
    List<IdentityState> damaged =
        List.of(
            state(full, wrongNonce, full.seq(), full.sigKeys().subList(0, 1)),
            state(full, full.powNonce(), -1, full.sigKeys().subList(0, 1)),
            state(full, full.powNonce(), full.seq(), List.of(shortKey)));

    for (IdentityState broken : damaged) {
      store.state = broken;

      assertThatThrownBy(identity()::refresh).isInstanceOf(StoreException.class);

      assertThat(store.saved).hasSize(saves);
      assertThat(store.state).isSameAs(broken);
    }
  }

  @Test
  void aRepairedStateIsReadAgainByTheSameInstance() throws Exception {
    identity().refresh();
    IdentityState full = store.state;
    byte[] wrongNonce = full.powNonce();
    wrongNonce[7]--;
    IdentityState broken = state(full, wrongNonce, full.seq(), full.sigKeys());
    store.state = broken;
    int saves = store.saved.size();
    OwnIdentity identity = identity();
    assertThatThrownBy(identity::refresh).isInstanceOf(StoreException.class);
    assertThat(store.saved).hasSize(saves);
    assertThat(store.state).isSameAs(broken);

    store.state = full;
    identity.refresh();

    assertThat(identity.current().orElseThrow().signedBundle()).isEqualTo(full.signedBundle());
  }

  /** Keys that could not be stored are not used by the instance that goes on running. */
  @Test
  void theSameInstanceSignsOnlyWithStoredKeysAfterTheFirstSaveFailed() throws Exception {
    OwnIdentity identity = identity();
    store.failAtNextSave(1, false);
    assertThatThrownBy(identity::refresh).isInstanceOf(StoreException.class);

    identity.refresh();

    assertPublishesTheStoredKeys(identity);

    IdentityState full = store.state;
    store.state =
        new IdentityState(
            full.anchorKeys(),
            full.powNonce(),
            full.seq(),
            full.sigKeys(),
            List.of(),
            full.signedBundle());
    OwnIdentity upgraded = identity();
    store.failAtNextSave(1, false);
    assertThatThrownBy(upgraded::refresh).isInstanceOf(StoreException.class);

    upgraded.refresh();

    assertThat(store.state.kemKeys()).hasSize(1);
    assertPublishesTheStoredKeys(upgraded);
  }

  /** A restarted node finds the published bundle to match the keys in the store. */
  private void assertPublishesTheStoredKeys(OwnIdentity identity) throws Exception {
    OwnIdentity restarted = identity();
    assertThat(restarted.refresh()).isEmpty();
    assertThat(restarted.current().orElseThrow().signedBundle())
        .isEqualTo(identity.current().orElseThrow().signedBundle());
  }

  private static IdentityState state(
      IdentityState from, byte[] powNonce, long seq, List<byte[]> sigKeys) {
    return new IdentityState(
        from.anchorKeys(), powNonce, seq, sigKeys, from.kemKeys(), from.signedBundle());
  }

  /** A stored bundle that says something else than this build would sign is replaced. */
  @Test
  void aStoredBundleWithOtherKeysOrSuitesIsSignedAnew() throws Exception {
    identity().refresh();
    BundleContent own = BundleContent.decode(counting.registry, storedBundle().bundle());
    List<BundleContent> others =
        List.of(
            other(own, own.sigKeys().subList(0, 1), own.kemKeys(), own.suites()),
            other(own, own.sigKeys(), List.of(), own.suites()),
            other(own, own.sigKeys(), own.kemKeys(), List.of()));
    Map<AlgId, PrivateKey> anchorKeys = new HashMap<>();
    for (byte[] key : store.state.anchorKeys()) {
      ByteBuffer buffer = ByteBuffer.wrap(key);
      AlgId algId = AlgId.readFrom(buffer);
      byte[] seed = new byte[buffer.remaining()];
      buffer.get(seed);
      anchorKeys.put(algId, new PrivateKey(algId, seed));
    }

    for (BundleContent other : others) {
      store.state =
          store.state.withSignedBundle(
              SignedBundle.encode(
                  counting.registry,
                  other.bytes(),
                  own.anchor()
                      .signatureSet()
                      .sign(
                          anchorKeys,
                          SignedBundle.SIGNATURE_CONTEXT.getBytes(StandardCharsets.US_ASCII),
                          other.bytes())));

      OwnIdentity restarted = identity();
      assertThat(restarted.refresh()).isPresent();

      assertThat(content(restarted).sigKeys()).isEqualTo(own.sigKeys());
      assertThat(content(restarted).kemKeys()).isEqualTo(own.kemKeys());
      assertThat(content(restarted).suites()).isEqualTo(own.suites());
    }
  }

  /** The state holds the bundle of other operational keys than its own. */
  @Test
  void aStoredBundleOfOtherKeysIsNeverHandedOut() throws Exception {
    identity().refresh();
    IdentityState own = store.state;
    MemoryStore elsewhere = new MemoryStore();
    identity(elsewhere).refresh();
    store.state =
        new IdentityState(
            own.anchorKeys(),
            own.powNonce(),
            own.seq(),
            elsewhere.state.sigKeys(),
            own.kemKeys(),
            own.signedBundle());
    OwnIdentity restarted = identity();

    // the renewal fails: nothing may be spoken with meanwhile
    store.failAtNextSave(1, false);
    assertThatThrownBy(restarted::refresh).isInstanceOf(StoreException.class);
    assertThat(restarted.speaker()).isEmpty();

    List<Boolean> handedOutWhileRenewing = new ArrayList<>();
    store.duringNextSave = () -> handedOutWhileRenewing.add(restarted.speaker().isPresent());
    assertThat(restarted.refresh()).isPresent();

    assertThat(handedOutWhileRenewing).containsExactly(false);
    assertThat(restarted.speaker().orElseThrow().bundle().signedBundle())
        .isNotEqualTo(own.signedBundle());
  }

  private SignedBundle storedBundle() throws BundleException {
    return SignedBundle.decode(counting.registry, store.state.signedBundle());
  }

  private BundleContent other(
      BundleContent own, List<PublicKey> sigKeys, List<PublicKey> kemKeys, List<SuiteId> suites) {
    return BundleContent.encode(
        counting.registry,
        own.anchor(),
        own.powNonce(),
        own.seq(),
        own.notAfter(),
        sigKeys,
        kemKeys,
        suites);
  }

  @Test
  void aReflectiveSerialiserWritesNoKeys() throws Exception {
    identity().refresh();

    assertThat(JsonParser.parseString(new Gson().toJson(store.state)).getAsJsonObject().keySet())
        .containsExactlyInAnyOrder("powNonce", "seq", "signedBundle", "hopKeyNotAfter");
  }

  @Test
  void missingKeysAreAddedAndThereOnesKept() throws Exception {
    identity().refresh();
    IdentityState full = store.state;
    store.state =
        new IdentityState(
            full.anchorKeys(),
            full.powNonce(),
            full.seq(),
            full.sigKeys().subList(0, 1),
            List.of(),
            full.signedBundle());

    OwnIdentity restarted = identity();
    assertThat(restarted.refresh()).isPresent();

    assertThat(store.state.anchorKeys()).containsExactlyElementsOf(full.anchorKeys());
    assertThat(store.state.sigKeys()).hasSize(2);
    assertThat(store.state.sigKeys().get(0)).isEqualTo(full.sigKeys().get(0));
    assertThat(store.state.kemKeys()).hasSize(1);
    assertThat(content(restarted).seq()).isEqualTo(START + 1);
    receiver().verify(restarted.current().orElseThrow().signedBundle());
  }

  @Test
  void aStoredBundleThatDoesNotVerifyIsSignedAnew() throws Exception {
    identity().refresh();
    byte[] broken = store.state.signedBundle();
    broken[broken.length - 1] ^= 1;
    store.state = store.state.withSignedBundle(broken);

    OwnIdentity restarted = identity();
    assertThat(restarted.refresh()).isPresent();

    assertThat(content(restarted).seq()).isEqualTo(START + 1);
  }

  @Test
  void aGoodStoredBundleIsPublishedWithoutSigning() throws Exception {
    identity().refresh();
    int signatures = counting.signedByFake.size();

    OwnIdentity restarted = identity();
    assertThat(restarted.refresh()).isEmpty();

    assertThat(restarted.current().orElseThrow().signedBundle())
        .isEqualTo(store.state.signedBundle());
    assertThat(counting.signedByFake).hasSize(signatures);
  }

  @Test
  void twoConcurrentRefreshesSignOneBundle() throws Exception {
    OwnIdentity identity = identity();
    CountDownLatch inSave = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    store.duringNextSave =
        () -> {
          inSave.countDown();
          await(release);
        };
    AtomicReference<Optional<String>> first = new AtomicReference<>();
    AtomicReference<Optional<String>> second = new AtomicReference<>();
    Thread one = refreshing(identity, first);
    Thread two = refreshing(identity, second);
    one.start();
    await(inSave);
    two.start();
    while (two.getState() != Thread.State.BLOCKED) {
      assertThat(two.isAlive()).isTrue();
      Thread.onSpinWait();
    }
    // reading does not wait for the refresh in progress
    assertThat(identity.current()).isEmpty();

    release.countDown();
    one.join(10_000);
    two.join(10_000);

    assertThat(first.get()).isPresent();
    assertThat(second.get()).isEmpty();
    assertThat(counting.signedByFake).hasSize(1);
  }

  private static Thread refreshing(OwnIdentity identity, AtomicReference<Optional<String>> result) {
    return new Thread(
        () -> {
          try {
            result.set(identity.refresh());
          } catch (GeneralSecurityException e) {
            throw new IllegalStateException(e);
          }
        });
  }

  private static void await(CountDownLatch latch) {
    try {
      latch.await();
    } catch (InterruptedException e) {
      throw new IllegalStateException(e);
    }
  }

  @Test
  void anUnreadableStoreIsNeitherOverwrittenNorReplaced() {
    store.unreadable = true;
    OwnIdentity identity = identity();

    assertThatThrownBy(identity::refresh).isInstanceOf(StoreException.class);

    assertThat(store.saved).isEmpty();
    assertThat(identity.current()).isEmpty();
  }

  @Test
  void aStoredAnchorThatDoesNotFitIsNotReplaced() throws Exception {
    identity().refresh();
    IdentityState full = store.state;
    store.state =
        new IdentityState(
            full.anchorKeys().subList(0, 2),
            full.powNonce(),
            full.seq(),
            full.sigKeys(),
            full.kemKeys(),
            full.signedBundle());
    int saves = store.saved.size();

    assertThatThrownBy(identity()::refresh).isInstanceOf(StoreException.class);

    assertThat(store.saved).hasSize(saves);
  }

  @Test
  void aRunWithNothingDueTouchesNoFileNoSignatureAndNoKey() throws Exception {
    OwnIdentity identity = identity();
    identity.refresh();
    int loads = store.loads;
    int saves = store.saved.size();
    int verifications = counting.verified.size();
    int signatures = counting.signedByFake.size();
    int rebuilt = counting.rebuiltByFake.get();

    for (int minute = 1; minute <= 3; minute++) {
      now = START + 60L * minute;
      assertThat(identity.refresh()).isEmpty();
    }

    assertThat(store.loads).isEqualTo(loads);
    assertThat(store.saved).hasSize(saves);
    assertThat(counting.verified).hasSize(verifications);
    assertThat(counting.signedByFake).hasSize(signatures);
    assertThat(counting.rebuiltByFake).hasValue(rebuilt);
  }

  /** The same instance, so that nothing is checked anew by loading. */
  @Test
  void aBundleSignedWhileTheClockWasAheadIsReplacedOnceItIsRight() throws Exception {
    now = START + 200 * DAY;
    OwnIdentity identity = identity();
    identity.refresh();
    long ahead = content(identity).seq();

    now = START;
    assertThat(identity.current()).isEmpty();
    assertThat(identity.refresh()).isPresent();

    assertThat(content(identity).seq()).isEqualTo(ahead + 1);
    receiver().verify(identity.current().orElseThrow().signedBundle());
  }

  /** The real algorithms; the one test that signs with SLH-DSA. */
  @Test
  void onlySeedsAreStoredAndTheyRebuildTheSameIdentity() throws Exception {
    OwnIdentity identity = OwnIdentity.forNode(() -> now, store, null);
    identity.refresh();

    List<byte[]> stored = new ArrayList<>(store.state.anchorKeys());
    stored.addAll(store.state.sigKeys());
    List<Integer> seedLengths = new ArrayList<>();
    List<SignatureSet.Member> members = new ArrayList<>(Protocol24Suites.nodeAnchorSet().members());
    members.addAll(Protocol24Suites.nodeOperationalSet().members());
    members.forEach(member -> seedLengths.add(member.signer().seedLength()));
    stored.addAll(store.state.kemKeys());
    seedLengths.add(Protocol23Suites.onion().keyAgreement().seedLength());
    assertThat(stored.stream().map(key -> key.length - AlgId.ENCODED_LENGTH).toList())
        .isEqualTo(seedLengths)
        .containsExactly(32, 32, 96, 32, 32, 32);
    assertThat(store.state.toString()).isEqualTo("IdentityState[seq=" + START + "]");
    PrivateKey hop =
        new PrivateKey(
            Protocol23Suites.onion().keyAgreement().algId(),
            Arrays.copyOfRange(store.state.kemKeys().get(0), 2, 34));
    assertThat(Protocol23Suites.onion().keyAgreement().keyPairFromPrivate(hop.bytes()).publicKey())
        .isEqualTo(content(identity).kemKeys().get(0));
    assertThat(ByteBuffer.wrap(store.state.kemKeys().get(0)).getShort()).isEqualTo((short) 0x0181);

    OwnIdentity restarted = OwnIdentity.forNode(() -> now, store, null);
    assertThat(restarted.refresh()).isEmpty();
    assertThat(content(restarted).anchor().tlv()).isEqualTo(content(identity).anchor().tlv());
    assertThat(restarted.current().orElseThrow().fingerprint())
        .isEqualTo(identity.current().orElseThrow().fingerprint());
  }

  private static final List<AlgId> ED_ONLY = List.of(AlgId.of(0x0201));
  private static final List<AlgId> HYBRID = List.of(AlgId.of(0x0201), AlgId.of(0x0203));
  private static final SuiteId O_C1 = SuiteId.of(0x0201);
  private static final SuiteId O_C2 = SuiteId.of(0x0202);

  /** The policy in effect, as the identity sees it. */
  private OwnBundlePolicy.Demand demand;

  /** Puts a new policy into effect that accepts these signature sets. */
  private void apply(long epoch, List<SuiteId> suites, List<List<AlgId>> accepted) {
    demand =
        new OwnBundlePolicy.Demand(new Object(), epoch, accepted::contains, List.copyOf(suites));
  }

  @SafeVarargs
  private void apply(long epoch, List<AlgId>... accepted) {
    apply(epoch, List.of(O_C1, O_C2), List.of(accepted));
  }

  private OwnIdentity following() {
    return new OwnIdentity(
        counting.registry,
        counting.registry.anchorSet("anchor-node-v1").orElseThrow(),
        Protocol24Suites.nodeOperationalSet(),
        () -> now,
        store,
        () -> demand);
  }

  private static List<AlgId> sigSet(OwnIdentity identity) {
    return content(identity).sigKeys().stream().map(PublicKey::algId).toList();
  }

  @Test
  void theSignatureSetGrowsAndShrinksWithThePolicyAndNoKeyIsDeleted() throws Exception {
    apply(1, ED_ONLY);
    OwnIdentity identity = following();
    identity.refresh();
    assertThat(sigSet(identity)).isEqualTo(ED_ONLY);
    assertThat(store.state.sigKeys()).hasSize(1);
    byte[] first = store.state.sigKeys().get(0);
    long seq = content(identity).seq();

    // of the two that are accepted, the one with more algorithms
    apply(2, ED_ONLY, HYBRID);
    assertThat(identity.refresh()).isPresent();
    assertThat(sigSet(identity)).isEqualTo(HYBRID);
    assertThat(store.state.sigKeys()).hasSize(2);
    assertThat(content(identity).seq()).isGreaterThan(seq);
    seq = content(identity).seq();
    List<byte[]> both = store.state.sigKeys();

    apply(3, ED_ONLY);
    assertThat(identity.refresh()).isPresent();
    assertThat(sigSet(identity)).isEqualTo(ED_ONLY);
    assertThat(store.state.sigKeys()).containsExactlyElementsOf(both);
    assertThat(store.state.sigKeys().get(0)).isEqualTo(first);
    assertThat(content(identity).seq()).isGreaterThan(seq);
    assertThat(identity.speaker().orElseThrow().sign(new byte[1], new byte[1]).algIds())
        .isEqualTo(ED_ONLY);
    assertNoSeqSignedTwice();
  }

  @Test
  void everyAppliedPolicyGetsANewSeqAlsoWithTheSameContent() throws Exception {
    apply(1, HYBRID);
    OwnIdentity identity = following();
    identity.refresh();
    BundleContent before = content(identity);

    apply(2, HYBRID);
    assertThat(identity.refresh()).isPresent();

    assertThat(content(identity).seq()).isGreaterThan(before.seq());
    assertThat(content(identity).sigKeys()).isEqualTo(before.sigKeys());
    assertThat(content(identity).suites()).isEqualTo(before.suites());
    assertThat(identity.refresh()).isEmpty();
  }

  @Test
  void aPolicyWithoutAnAcceptedSignatureSetLeavesTheOneInUse() throws Exception {
    apply(1, ED_ONLY);
    OwnIdentity identity = following();
    identity.refresh();
    assertThat(identity.epochWithoutSignatureSet()).isEqualTo(-1);

    apply(2, List.of(AlgId.of(0x0203)));
    assertThat(identity.refresh()).isPresent();

    assertThat(sigSet(identity)).isEqualTo(ED_ONLY);
    assertThat(identity.epochWithoutSignatureSet()).isEqualTo(2);
  }

  @Test
  void theSuitesFollowThePolicyAndStayIfItAcceptsNone() throws Exception {
    apply(1, HYBRID);
    OwnIdentity identity = following();
    identity.refresh();

    apply(2, List.of(O_C2, O_C1), List.of(HYBRID));
    identity.refresh();
    assertThat(content(identity).suites()).containsExactly(O_C2, O_C1);

    apply(3, List.of(), List.of(HYBRID));
    identity.refresh();
    assertThat(content(identity).suites()).containsExactly(O_C2, O_C1);
  }

  @Test
  void itTellsForWhichPolicyTheBundleIsPublished() throws Exception {
    apply(4, HYBRID);
    OwnIdentity identity = following();
    assertThat(identity.isPublishedFor(4)).isFalse();
    assertThat(identity.isPublishedForCurrentPolicy()).isFalse();

    identity.refresh();
    assertThat(identity.isPublishedFor(4)).isTrue();
    assertThat(identity.isPublishedFor(5)).isFalse();
    assertThat(identity.isPublishedForCurrentPolicy()).isTrue();

    apply(5, ED_ONLY);
    assertThat(identity.isPublishedForCurrentPolicy()).isFalse();
    store.failAtNextSave(1, false);
    assertThatThrownBy(identity::refresh).isInstanceOf(StoreException.class);
    assertThat(identity.isPublishedFor(5)).isFalse();

    identity.refresh();
    assertThat(identity.isPublishedFor(5)).isTrue();
    assertThat(identity.isPublishedForCurrentPolicy()).isTrue();
  }

  @Test
  void aPolicyAppliedWhileSigningGetsABundleOfItsOwn() throws Exception {
    apply(1, HYBRID);
    OwnIdentity identity = following();
    identity.refresh();

    apply(2, HYBRID);
    // the save of the reserved seq, between reading the policy and publishing
    store.duringNextSave = () -> apply(3, HYBRID);
    assertThat(identity.refresh()).isPresent();
    long seq = content(identity).seq();

    assertThat(identity.isPublishedFor(2)).isTrue();
    assertThat(identity.isPublishedFor(3)).isFalse();
    assertThat(identity.isPublishedForCurrentPolicy()).isFalse();
    assertThat(identity.refresh()).isPresent();
    assertThat(content(identity).seq()).isGreaterThan(seq);
    assertThat(identity.isPublishedFor(3)).isTrue();
  }

  /**
   * At the start the node speaks with the stored bundle until the new one is signed, also if the
   * policy does not accept its signature set any more, and also if creating the keys of the new one
   * fails.
   */
  @Test
  void theStoredBundleIsPublishedBeforeKeysForTheNewOneAreCreated() throws Exception {
    apply(1, ED_ONLY);
    following().refresh();
    byte[] old = store.state.signedBundle();

    apply(2, HYBRID);
    OwnIdentity restarted = following();
    store.failAtNextSave(1, false);
    assertThatThrownBy(restarted::refresh).isInstanceOf(StoreException.class);
    assertThat(restarted.speaker().orElseThrow().bundle().signedBundle()).isEqualTo(old);
    assertThat(restarted.isPublishedFor(2)).isFalse();

    List<byte[]> spokenWhileRenewing = new ArrayList<>();
    store.duringNextSave =
        () -> spokenWhileRenewing.add(restarted.current().orElseThrow().signedBundle());
    assertThat(restarted.refresh()).isPresent();
    assertThat(spokenWhileRenewing).containsExactly(old);
    assertThat(sigSet(restarted)).isEqualTo(HYBRID);
  }

  /**
   * A crash at each save that follows a policy change, which are the new keys, the reserved seq and
   * the signed bundle, before or after it was kept: the restarted node ends up with the bundle the
   * policy demands, under a seq that was never signed before.
   */
  @Test
  void aCrashAtAnySaveAfterAPolicyChangeIsMadeUpForAtTheStart() throws Exception {
    for (int nth = 1; nth <= 3; nth++) {
      for (boolean kept : new boolean[] {false, true}) {
        store.state = null;
        store.failAtSave = 0;
        apply(1, ED_ONLY);
        OwnIdentity identity = following();
        identity.refresh();
        long seq = content(identity).seq();

        apply(2, HYBRID);
        store.failAtNextSave(nth, kept);
        assertThatThrownBy(identity::refresh).isInstanceOf(StoreException.class);
        // the old bundle is still the published one
        assertThat(sigSet(identity)).isEqualTo(ED_ONLY);

        OwnIdentity restarted = following();
        restarted.refresh();

        assertThat(sigSet(restarted)).as("save %d, kept %s", nth, kept).isEqualTo(HYBRID);
        assertThat(content(restarted).seq()).isGreaterThan(seq);
        assertThat(restarted.isPublishedFor(2)).isTrue();
        assertNoSeqSignedTwice();
      }
    }
  }

  /** The policy was stored and the node stopped before or after it signed for it. */
  @Test
  void aRestartSignsOnlyIfTheContentDiffers() throws Exception {
    apply(1, HYBRID);
    following().refresh();
    int signed = counting.signedByFake.size();

    // stopped before signing for epoch 2, which demands the same content
    apply(2, HYBRID);
    OwnIdentity restarted = following();
    assertThat(restarted.refresh()).isEmpty();
    assertThat(restarted.isPublishedFor(2)).isTrue();
    assertThat(counting.signedByFake).hasSize(signed);

    apply(3, ED_ONLY);
    restarted = following();
    assertThat(restarted.refresh()).isPresent();
    assertThat(sigSet(restarted)).isEqualTo(ED_ONLY);

    // signed for epoch 3 already
    assertThat(following().refresh()).isEmpty();
  }

  @Test
  void withoutAPolicyItIsPublishedOnlyWhileTheBundleIsAccepted() throws Exception {
    OwnIdentity identity = identity();
    assertThat(identity.isPublishedForCurrentPolicy()).isFalse();

    identity.refresh();
    assertThat(identity.isPublishedForCurrentPolicy()).isTrue();
    assertThat(identity.isPublishedFor(0)).isFalse();

    now += 31 * DAY;
    assertThat(identity.isPublishedForCurrentPolicy()).isFalse();
  }

  @Test
  void anExpiredBundleIsPublishedForNoPolicy() throws Exception {
    apply(4, HYBRID);
    OwnIdentity identity = following();
    identity.refresh();

    now += 31 * DAY;

    assertThat(identity.isPublishedFor(4)).isFalse();
    assertThat(identity.isPublishedForCurrentPolicy()).isFalse();
  }
}
