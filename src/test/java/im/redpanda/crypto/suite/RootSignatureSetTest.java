package im.redpanda.crypto.suite;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.SignatureBlock;
import im.redpanda.crypto.Signer;
import im.redpanda.crypto.Verifier;
import im.redpanda.crypto.policy.TestRoots;
import java.nio.charset.StandardCharsets;
import java.security.InvalidKeyException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Root signatures. The real SLH-DSA signs once per run; every other signature uses a fake. */
class RootSignatureSetTest {

  private static final AlgId ED25519 = AlgId.of(0x0201);
  private static final AlgId SLH_DSA = AlgId.of(0x0210);
  private static final int TESTNET = 0x8001;
  private static final byte[] MESSAGE = "root message".getBytes(StandardCharsets.US_ASCII);
  private static final Map<AlgId, PublicKey> KEYS = TestRoots.TESTNET.publicKeys();
  private static final Map<AlgId, PrivateKey> PRIVATE_KEYS = TestRoots.TESTNET.privateKeys();

  private static SignatureBlock realBlock;

  private CountingRootRegistry counting;
  private RootSignatureSet set;

  @BeforeAll
  static void signOnce() throws Exception {
    realBlock =
        Protocol24Suites.registry()
            .rootProfile(TESTNET)
            .orElseThrow()
            .sign(PRIVATE_KEYS, RootPurpose.POLICY, MESSAGE);
  }

  @BeforeEach
  void fresh() {
    counting = new CountingRootRegistry(false);
    set = counting.profile(TESTNET);
  }

  private boolean verify(SignatureBlock block) {
    return set.verify(KEYS, RootPurpose.POLICY, MESSAGE, block);
  }

  private boolean cheapest(SignatureBlock block) {
    return set.verifyCheapest(KEYS, RootPurpose.POLICY, MESSAGE, block);
  }

  @Test
  void aRealSignatureVerifiesBothMembersInOrder() {
    assertThat(set.hasShape(realBlock)).isTrue();
    assertThat(counting.verified).isEmpty();
    assertThat(verify(realBlock)).isTrue();
    assertThat(counting.verified).containsExactly(ED25519, SLH_DSA);
  }

  @Test
  void theCheapestCheckRunsEd25519Only() {
    assertThat(cheapest(realBlock)).isTrue();
    assertThat(cheapest(broken(1))).as("SLH-DSA is not looked at").isTrue();
    assertThat(cheapest(broken(0))).isFalse();
    assertThat(counting.verified).containsExactly(ED25519, ED25519, ED25519);
  }

  @Test
  void eachBrokenSignatureFailsAndABrokenEd25519StopsBeforeSlhDsa() {
    assertThat(verify(broken(0))).isFalse();
    assertThat(counting.verified).containsExactly(ED25519);
    counting.verified.clear();
    assertThat(verify(broken(1))).isFalse();
    assertThat(counting.verified).containsExactly(ED25519, SLH_DSA);
  }

  @Test
  void aBlockOfTheWrongShapeIsRejectedBeforeAnyVerifier() {
    List<SignatureBlock> wrong = new ArrayList<>();
    wrong.add(null);
    wrong.add(new SignatureBlock(List.of(entry(0))));
    wrong.add(new SignatureBlock(List.of(entry(1))));
    wrong.add(
        new SignatureBlock(
            List.of(entry(0), new SignatureBlock.Entry(AlgId.of(0x0203), new byte[64]))));
    wrong.add(
        new SignatureBlock(
            List.of(entry(0), entry(1), new SignatureBlock.Entry(AlgId.of(0x0300), new byte[64]))));
    for (int member = 0; member < 2; member++) {
      int length = entry(member).signature().length;
      for (int other : new int[] {0, length - 1, length + 1}) {
        List<SignatureBlock.Entry> entries = new ArrayList<>(realBlock.entries());
        entries.set(
            member,
            new SignatureBlock.Entry(
                entry(member).algId(), Arrays.copyOf(entry(member).signature(), other)));
        wrong.add(new SignatureBlock(entries));
      }
    }
    for (SignatureBlock block : wrong) {
      assertThat(set.hasShape(block)).isFalse();
      assertThat(verify(block)).isFalse();
      assertThat(cheapest(block)).isFalse();
    }
    assertThat(counting.verified).isEmpty();
  }

  @Test
  void aWrongKeySetOrMessageYieldsFalse() {
    Map<AlgId, PublicKey> missing = new HashMap<>(KEYS);
    missing.remove(SLH_DSA);
    for (Map<AlgId, PublicKey> wrong : List.of(missing, Map.<AlgId, PublicKey>of())) {
      assertThat(set.verify(wrong, RootPurpose.POLICY, MESSAGE, realBlock)).isFalse();
      assertThat(set.verifyCheapest(wrong, RootPurpose.POLICY, MESSAGE, realBlock)).isFalse();
    }
    assertThat(set.verify(KEYS, RootPurpose.POLICY, null, realBlock)).isFalse();
    assertThat(counting.verified).isEmpty();
    assertThat(set.verify(KEYS, RootPurpose.POLICY, new byte[1], realBlock)).isFalse();
    assertThat(
            set.verify(TestRoots.PRODUCTION.publicKeys(), RootPurpose.POLICY, MESSAGE, realBlock))
        .isFalse();
    assertThatThrownBy(() -> set.verify(KEYS, null, MESSAGE, realBlock))
        .isInstanceOf(NullPointerException.class);
  }

  @Test
  void theSignedBytesAreThePrefixAndTheMessage() throws Exception {
    CountingRootRegistry fake = new CountingRootRegistry(true);
    fake.profile(TESTNET).sign(PRIVATE_KEYS, RootPurpose.POLICY, MESSAGE);
    byte[] expected = "rp-policy-v1root message".getBytes(StandardCharsets.US_ASCII);
    assertThat(fake.signed).hasSize(2).allSatisfy(bytes -> assertThat(bytes).isEqualTo(expected));
  }

  @Test
  void rootAndSetSignaturesOfTheSameKeysDoNotVerifyAsEachOther() throws Exception {
    CountingRootRegistry fake = new CountingRootRegistry(true);
    RootSignatureSet root = fake.profile(TESTNET);
    SignatureSet plain = new SignatureSet("plain", root.members());
    byte[] context = "rp-policy-v1".getBytes(StandardCharsets.US_ASCII);
    SignatureBlock rootBlock = root.sign(PRIVATE_KEYS, RootPurpose.POLICY, MESSAGE);
    SignatureBlock plainBlock = plain.sign(PRIVATE_KEYS, context, MESSAGE);

    assertThat(root.verify(KEYS, RootPurpose.POLICY, MESSAGE, rootBlock)).isTrue();
    assertThat(plain.verify(KEYS, context, MESSAGE, plainBlock)).isTrue();
    assertThat(plain.verify(KEYS, context, MESSAGE, rootBlock)).isFalse();
    assertThat(plain.verify(KEYS, new byte[0], MESSAGE, rootBlock)).isFalse();
    assertThat(root.verify(KEYS, RootPurpose.POLICY, MESSAGE, plainBlock)).isFalse();
    for (int i = 0; i < 2; i++) {
      List<SignatureBlock.Entry> mixed = new ArrayList<>(rootBlock.entries());
      mixed.set(i, plainBlock.entries().get(i));
      assertThat(root.verify(KEYS, RootPurpose.POLICY, MESSAGE, new SignatureBlock(mixed)))
          .isFalse();
    }
  }

  @Test
  void noPublicMethodHandsOutASignatureSet() {
    assertThat(RootSignatureSet.class.getMethods())
        .noneMatch(method -> method.getReturnType() == SignatureSet.class);
  }

  @Test
  void encodedKeysBecomeHandlesInProfileOrder() throws Exception {
    CountingRootRegistry fake = new CountingRootRegistry(true);
    RootSignatureSet root = fake.profile(TESTNET);
    List<byte[]> privateKeys = PRIVATE_KEYS.values().stream().map(PrivateKey::bytes).toList();
    Map<AlgId, KeyPair> pairs = root.keyPairs(privateKeys);
    Map<AlgId, PublicKey> publicKeys = root.publicKeys(TestRoots.TESTNET.encodedPublicKeys());

    assertThat(pairs.keySet()).containsExactly(ED25519, SLH_DSA);
    assertThat(publicKeys.keySet()).containsExactly(ED25519, SLH_DSA);
    for (AlgId id : root.algIds()) {
      assertThat(pairs.get(id).publicKey().bytes()).isEqualTo(publicKeys.get(id).bytes());
    }
    assertThatThrownBy(() -> root.keyPairs(privateKeys.subList(0, 1)))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> root.keyPairs(List.of(privateKeys.get(0), new byte[1])))
        .isInstanceOf(InvalidKeyException.class);
  }

  @Test
  void noPublicMethodHandsOutASignerOrVerifier() {
    assertThat(RootSignatureSet.class.getMethods())
        .noneMatch(
            method ->
                method.getGenericReturnType().getTypeName().contains(".SignatureSet$Member")
                    || method.getReturnType() == Signer.class
                    || method.getReturnType() == Verifier.class);
  }

  @Test
  void signNeedsExactlyOneKeyPerMember() {
    Map<AlgId, PrivateKey> missing = new HashMap<>(PRIVATE_KEYS);
    missing.remove(SLH_DSA);
    assertThatThrownBy(() -> set.sign(missing, RootPurpose.POLICY, MESSAGE))
        .isInstanceOf(IllegalArgumentException.class);
  }

  private static SignatureBlock.Entry entry(int index) {
    return realBlock.entries().get(index);
  }

  private static SignatureBlock broken(int index) {
    List<SignatureBlock.Entry> entries = new ArrayList<>(realBlock.entries());
    byte[] signature = entry(index).signature();
    signature[signature.length / 2] ^= 1;
    entries.set(index, new SignatureBlock.Entry(entry(index).algId(), signature));
    return new SignatureBlock(entries);
  }
}
