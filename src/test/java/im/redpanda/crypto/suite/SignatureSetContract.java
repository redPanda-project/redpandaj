package im.redpanda.crypto.suite;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.SignatureBlock;
import im.redpanda.crypto.Verifier;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

/**
 * Contract of a {@link SignatureSet} (SPEC-crypto-agility §8.3: all members required, order, a
 * missing or extra component fails), run over the registered sets. Every case reuses one block
 * signed in {@link #signOnce()}, so a set with SLH-DSA signs only once per run (plus the other
 * set's block for the set-binding case).
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
abstract class SignatureSetContract {

  private static final byte[] CONTEXT = "rp-test-context".getBytes(StandardCharsets.US_ASCII);
  private static final byte[] MESSAGE =
      "redpanda signature set contract".getBytes(StandardCharsets.UTF_8);

  /** An id no registered algorithm uses, below and above every real one. */
  private static final AlgId FOREIGN_LOW = AlgId.of(0x0001);

  private static final AlgId FOREIGN_HIGH = AlgId.of(0xFFFE);

  private Map<AlgId, KeyPair> keys;
  private SignatureBlock block;

  /** The set under test. */
  protected abstract SignatureSet set();

  /** A registered set that shares at least one member with {@link #set()} but not its id list. */
  protected abstract SignatureSet otherSetSharingAMember();

  @BeforeAll
  void signOnce() throws Exception {
    keys = new LinkedHashMap<>();
    for (SignatureSet.Member member : set().members()) {
      keys.put(member.algId(), member.signer().generateKeyPair());
    }
    block = set().sign(privateKeys(keys), CONTEXT, MESSAGE);
  }

  @Test
  void roundTrip() {
    assertThat(block.algIds()).isEqualTo(set().algIds());
    for (int i = 0; i < block.size(); i++) {
      assertThat(block.entries().get(i).signature())
          .hasSize(set().members().get(i).signer().signatureLength());
    }
    assertThat(set().verify(publicKeys(keys), CONTEXT, MESSAGE, block)).isTrue();
  }

  @Test
  void everyMemberIsRequired() {
    for (int i = 0; i < block.size(); i++) {
      List<SignatureBlock.Entry> entries = new ArrayList<>(block.entries());
      entries.remove(i);
      assertThat(set().verify(publicKeys(keys), CONTEXT, MESSAGE, new SignatureBlock(entries)))
          .as("block without %s", block.algIds().get(i))
          .isFalse();
    }
  }

  @Test
  void aForeignOrMissingEntryIsRejectedBeforeAnyVerifierRuns() {
    AtomicInteger calls = new AtomicInteger();
    SignatureSet counting = countingTwin(calls);
    Map<AlgId, PublicKey> publicKeys = publicKeys(keys);

    List<SignatureBlock.Entry> low = new ArrayList<>(block.entries());
    low.add(0, new SignatureBlock.Entry(FOREIGN_LOW, new byte[64]));
    List<SignatureBlock.Entry> high = new ArrayList<>(block.entries());
    high.add(new SignatureBlock.Entry(FOREIGN_HIGH, new byte[64]));
    List<SignatureBlock.Entry> missing = new ArrayList<>(block.entries());
    missing.remove(missing.size() - 1);

    for (List<SignatureBlock.Entry> entries : List.of(low, high, missing)) {
      assertThat(counting.verify(publicKeys, CONTEXT, MESSAGE, new SignatureBlock(entries)))
          .isFalse();
    }
    assertThat(counting.verify(publicKeys, CONTEXT, MESSAGE, null)).isFalse();
    assertThat(calls).as("no verifier may run for a block of the wrong shape").hasValue(0);

    assertThat(counting.verify(publicKeys, CONTEXT, MESSAGE, block)).isTrue();
    assertThat(calls).as("all members verify, not any").hasValue(set().members().size());
  }

  /** Duplicates and a reordered block cannot reach {@code verify}: the block type rejects them. */
  @Test
  void duplicateAndReorderedEntriesCannotBeBuilt() {
    List<SignatureBlock.Entry> duplicate = new ArrayList<>(block.entries());
    duplicate.add(block.entries().get(block.size() - 1));
    assertThatThrownBy(() -> new SignatureBlock(duplicate))
        .isInstanceOf(IllegalArgumentException.class);
    if (block.size() > 1) {
      List<SignatureBlock.Entry> reversed = new ArrayList<>(block.entries()).reversed();
      assertThatThrownBy(() -> new SignatureBlock(reversed))
          .isInstanceOf(IllegalArgumentException.class);
    }
  }

  @Test
  void theContextIsBound() {
    Map<AlgId, PublicKey> publicKeys = publicKeys(keys);
    assertThat(
            set()
                .verify(
                    publicKeys,
                    "rp-other-context".getBytes(StandardCharsets.US_ASCII),
                    MESSAGE,
                    block))
        .isFalse();
    assertThat(set().verify(publicKeys, new byte[0], MESSAGE, block)).isFalse();
  }

  @Test
  void theMessageIsBound() {
    byte[] other = MESSAGE.clone();
    other[0] ^= 1;
    assertThat(set().verify(publicKeys(keys), CONTEXT, other, block)).isFalse();
    assertThat(set().verify(publicKeys(keys), CONTEXT, new byte[0], block)).isFalse();
  }

  /**
   * A component signature of another set with the same member and key does not verify here, since
   * the signed id list differs.
   */
  @Test
  void theSetIsBound() throws Exception {
    SignatureSet other = otherSetSharingAMember();
    assertThat(other.algIds()).isNotEqualTo(set().algIds());
    Map<AlgId, KeyPair> otherKeys = new LinkedHashMap<>();
    for (SignatureSet.Member member : other.members()) {
      KeyPair shared = keys.get(member.algId());
      otherKeys.put(member.algId(), shared != null ? shared : member.signer().generateKeyPair());
    }
    SignatureBlock otherBlock = other.sign(privateKeys(otherKeys), CONTEXT, MESSAGE);

    int swapped = 0;
    List<SignatureBlock.Entry> mixed = new ArrayList<>();
    for (SignatureBlock.Entry entry : block.entries()) {
      SignatureBlock.Entry replacement =
          otherBlock.entries().stream()
              .filter(candidate -> candidate.algId().equals(entry.algId()))
              .findFirst()
              .orElse(entry);
      swapped += replacement == entry ? 0 : 1;
      mixed.add(replacement);
    }
    assertThat(swapped).isPositive();
    assertThat(set().verify(publicKeys(keys), CONTEXT, MESSAGE, new SignatureBlock(mixed)))
        .isFalse();
    assertThat(set().verify(publicKeys(keys), CONTEXT, MESSAGE, otherBlock)).isFalse();
  }

  @Test
  void aTamperedComponentFails() {
    for (int i = 0; i < block.size(); i++) {
      List<SignatureBlock.Entry> entries = new ArrayList<>(block.entries());
      byte[] signature = entries.get(i).signature();
      signature[signature.length / 2] ^= 0x01;
      entries.set(i, new SignatureBlock.Entry(entries.get(i).algId(), signature));
      assertThat(set().verify(publicKeys(keys), CONTEXT, MESSAGE, new SignatureBlock(entries)))
          .as("tampered %s", entries.get(i).algId())
          .isFalse();
    }
  }

  @Test
  void hostileSignatureLengthsYieldFalse() {
    for (byte[] signature : new byte[][] {new byte[0], new byte[1], new byte[70_000]}) {
      List<SignatureBlock.Entry> entries = new ArrayList<>(block.entries());
      entries.set(0, new SignatureBlock.Entry(entries.get(0).algId(), signature));
      assertThat(set().verify(publicKeys(keys), CONTEXT, MESSAGE, new SignatureBlock(entries)))
          .isFalse();
    }
  }

  /** A wrong public-key set yields {@code false}, as a port does for a key of another algorithm. */
  @Test
  void aWrongPublicKeySetYieldsFalse() {
    Map<AlgId, PublicKey> publicKeys = publicKeys(keys);
    AlgId first = set().algIds().get(0);

    Map<AlgId, PublicKey> missing = new HashMap<>(publicKeys);
    missing.remove(first);
    Map<AlgId, PublicKey> extra = new HashMap<>(publicKeys);
    extra.put(FOREIGN_HIGH, new PublicKey(FOREIGN_HIGH, new byte[32]));
    Map<AlgId, PublicKey> mislabelled = new HashMap<>(publicKeys);
    mislabelled.put(first, new PublicKey(FOREIGN_HIGH, publicKeys.get(first).bytes()));
    Map<AlgId, PublicKey> otherKey = new HashMap<>(publicKeys);
    otherKey.put(first, set().members().get(0).signer().generateKeyPair().publicKey());

    for (Map<AlgId, PublicKey> wrong : List.of(missing, extra, mislabelled, otherKey)) {
      assertThat(set().verify(wrong, CONTEXT, MESSAGE, block)).isFalse();
    }
    assertThat(set().verify(null, CONTEXT, MESSAGE, block)).isFalse();
  }

  @Test
  void signRejectsAMissingExtraOrForeignKey() {
    Map<AlgId, PrivateKey> privateKeys = privateKeys(keys);
    AlgId first = set().algIds().get(0);

    Map<AlgId, PrivateKey> missing = new HashMap<>(privateKeys);
    missing.remove(first);
    Map<AlgId, PrivateKey> extra = new HashMap<>(privateKeys);
    extra.put(FOREIGN_HIGH, new PrivateKey(FOREIGN_HIGH, new byte[32]));
    Map<AlgId, PrivateKey> mislabelled = new HashMap<>(privateKeys);
    mislabelled.put(first, new PrivateKey(FOREIGN_HIGH, privateKeys.get(first).bytes()));

    for (Map<AlgId, PrivateKey> wrong : List.of(missing, extra, mislabelled)) {
      assertThatThrownBy(() -> set().sign(wrong, CONTEXT, MESSAGE))
          .isInstanceOf(IllegalArgumentException.class);
    }
  }

  /**
   * Review 08 finding 7: a {@code null} message is peer input and yields {@code false} (no verifier
   * runs); a {@code null} context is the caller's own error and throws.
   */
  @Test
  void aNullMessageYieldsFalseAndANullContextThrows() {
    AtomicInteger calls = new AtomicInteger();
    SignatureSet counting = countingTwin(calls);

    assertThat(counting.verify(publicKeys(keys), CONTEXT, null, block)).isFalse();
    assertThat(counting.verify(publicKeys(keys), CONTEXT, null, null)).isFalse();
    assertThat(calls).hasValue(0);
    assertThatThrownBy(() -> set().verify(publicKeys(keys), null, MESSAGE, block))
        .isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> set().verify(publicKeys(keys), null, null, block))
        .isInstanceOf(NullPointerException.class);
  }

  @Test
  void aContextOf256BytesIsRejected() {
    byte[] tooLong = new byte[SignatureSet.MAX_CONTEXT_LENGTH + 1];
    assertThatThrownBy(() -> set().sign(privateKeys(keys), tooLong, MESSAGE))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("256");
    assertThatThrownBy(() -> set().verify(publicKeys(keys), tooLong, MESSAGE, block))
        .isInstanceOf(IllegalArgumentException.class);
    assertThat(set().signedBytes(new byte[SignatureSet.MAX_CONTEXT_LENGTH], MESSAGE))
        .hasSize(9 + 1 + 255 + 2 + 2 * set().algIds().size() + MESSAGE.length);
  }

  /** The same set with every verifier wrapped in a call counter. */
  private SignatureSet countingTwin(AtomicInteger calls) {
    List<SignatureSet.Member> members = new ArrayList<>();
    for (SignatureSet.Member member : set().members()) {
      Verifier inner = member.verifier();
      Verifier counting =
          new Verifier() {
            @Override
            public AlgId algId() {
              return inner.algId();
            }

            @Override
            public int publicKeyLength() {
              return inner.publicKeyLength();
            }

            @Override
            public int signatureLength() {
              return inner.signatureLength();
            }

            @Override
            public PublicKey publicKey(byte[] encoded) throws java.security.InvalidKeyException {
              return inner.publicKey(encoded);
            }

            @Override
            public boolean verify(PublicKey publicKey, byte[] message, byte[] signature) {
              calls.incrementAndGet();
              return inner.verify(publicKey, message, signature);
            }
          };
      members.add(new SignatureSet.Member(member.signer(), counting));
    }
    return new SignatureSet(set().name(), members);
  }

  private static Map<AlgId, PrivateKey> privateKeys(Map<AlgId, KeyPair> pairs) {
    Map<AlgId, PrivateKey> result = new HashMap<>();
    pairs.forEach((algId, pair) -> result.put(algId, pair.privateKey()));
    return result;
  }

  private static Map<AlgId, PublicKey> publicKeys(Map<AlgId, KeyPair> pairs) {
    Map<AlgId, PublicKey> result = new HashMap<>();
    pairs.forEach((algId, pair) -> result.put(algId, pair.publicKey()));
    return result;
  }
}
