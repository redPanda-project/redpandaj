package im.redpanda.crypto.policy;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.SignatureBlock;
import im.redpanda.crypto.suite.CountingRootRegistry;
import im.redpanda.crypto.suite.RootPurpose;
import java.security.InvalidKeyException;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Root profiles bound to keys, and the root a build trusts. SLH-DSA is faked. */
class RootProfileTest {

  private static final byte[] MESSAGE = {1, 2, 3};
  private static final AlgId ED25519 = AlgId.of(0x0201);
  private static final AlgId SLH_DSA = AlgId.of(0x0210);

  private final CountingRootRegistry fake = new CountingRootRegistry(true);

  private RootProfile profile(TestRoots.TestRoot root) throws InvalidKeyException {
    return RootProfile.of(fake.registry, root.profileId(), root.encodedPublicKeys());
  }

  private SignatureBlock sign(TestRoots.TestRoot root) throws InvalidKeyException {
    return fake.profile(root.profileId()).sign(root.privateKeys(), RootPurpose.POLICY, MESSAGE);
  }

  @Test
  void aProfileVerifiesTheSignaturesOfItsKeysOnly() throws Exception {
    RootProfile testnet = profile(TestRoots.TESTNET);
    RootProfile production = profile(TestRoots.PRODUCTION);
    assertThat(testnet.id()).isEqualTo(0x8001);
    assertThat(testnet.testnet()).isTrue();
    assertThat(production.id()).isEqualTo(1);
    assertThat(production.testnet()).isFalse();

    SignatureBlock block = sign(TestRoots.TESTNET);
    assertThat(testnet.hasShape(block)).isTrue();
    assertThat(testnet.verifyCheapest(RootPurpose.POLICY, MESSAGE, block)).isTrue();
    assertThat(testnet.verify(RootPurpose.POLICY, MESSAGE, block)).isTrue();
    assertThat(production.verifyCheapest(RootPurpose.POLICY, MESSAGE, block)).isFalse();
    assertThat(production.verify(RootPurpose.POLICY, MESSAGE, block)).isFalse();
  }

  @Test
  void onlyTheFullCheckLooksAtTheSecondSignature() throws Exception {
    RootProfile testnet = profile(TestRoots.TESTNET);
    List<SignatureBlock.Entry> entries = new ArrayList<>(sign(TestRoots.TESTNET).entries());
    byte[] signature = entries.get(1).signature();
    signature[0] ^= 1;
    entries.set(1, new SignatureBlock.Entry(entries.get(1).algId(), signature));
    SignatureBlock block = new SignatureBlock(entries);

    assertThat(testnet.hasShape(block)).isTrue();
    assertThat(testnet.verifyCheapest(RootPurpose.POLICY, MESSAGE, block)).isTrue();
    assertThat(fake.verified).containsExactly(ED25519);
    fake.verified.clear();
    assertThat(testnet.verify(RootPurpose.POLICY, MESSAGE, block)).isFalse();
    assertThat(fake.verified).containsExactly(ED25519, SLH_DSA);
  }

  @Test
  void aBlockWithAMissingSignatureHasNotTheShape() throws Exception {
    RootProfile testnet = profile(TestRoots.TESTNET);
    SignatureBlock block = new SignatureBlock(List.of(sign(TestRoots.TESTNET).entries().get(0)));

    assertThat(testnet.hasShape(block)).isFalse();
    assertThat(testnet.verifyCheapest(RootPurpose.POLICY, MESSAGE, block)).isFalse();
    assertThat(testnet.verify(RootPurpose.POLICY, MESSAGE, block)).isFalse();
    assertThat(fake.verified).isEmpty();
  }

  @Test
  void theTwoTestRootsHaveDifferentKeys() {
    for (int i = 0; i < 2; i++) {
      assertThat(TestRoots.TESTNET.encodedPublicKeys().get(i))
          .isNotEqualTo(TestRoots.PRODUCTION.encodedPublicKeys().get(i));
    }
  }

  @Test
  void unknownIdWrongCountAndBadKeysAreRefused() {
    List<byte[]> keys = TestRoots.TESTNET.encodedPublicKeys();
    assertThatThrownBy(() -> RootProfile.of(fake.registry, 2, keys))
        .isInstanceOf(IllegalArgumentException.class);
    for (List<byte[]> count :
        List.of(
            List.<byte[]>of(),
            keys.subList(0, 1),
            List.of(keys.get(0), keys.get(1), keys.get(1)))) {
      assertThatThrownBy(() -> RootProfile.of(fake.registry, 0x8001, count))
          .isInstanceOf(IllegalArgumentException.class);
    }
    for (List<byte[]> bad :
        List.of(
            List.of(keys.get(1), keys.get(0)),
            List.of(keys.get(0), new byte[63]),
            List.of(new byte[31], keys.get(1)))) {
      assertThatThrownBy(() -> RootProfile.of(fake.registry, 0x8001, bad))
          .isInstanceOf(InvalidKeyException.class);
    }
  }

  @Test
  void aTrustedRootCopiesItsBaseline() {
    RootProfile profile = TestRoots.TESTNET.profile();
    byte[] baseline = {7};
    TrustedRoot root = new TrustedRoot(profile, 1, baseline);
    baseline[0] = 8;
    root.signedBaseline()[0] = 9;
    assertThat(root.signedBaseline()).containsExactly(7);
    assertThat(root.profile()).isSameAs(profile);
    assertThat(root.minPolicyEpoch()).isEqualTo(1);
    assertThatThrownBy(() -> new TrustedRoot(profile, 0, baseline))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new TrustedRoot(profile, 1, new byte[0]))
        .isInstanceOf(IllegalArgumentException.class);
  }
}
