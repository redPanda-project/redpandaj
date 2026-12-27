package im.redpanda.crypto.policy;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.ByteString;
import com.google.protobuf.UnknownFieldSet;
import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.policy.UpdateStatement.Artifact;
import im.redpanda.crypto.proto.Signature;
import im.redpanda.crypto.proto.SignatureBlock;
import im.redpanda.crypto.suite.CountingRootRegistry;
import im.redpanda.crypto.suite.Protocol24Suites;
import java.security.InvalidKeyException;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;

class UpdateVerifierTest {

  private static final int TESTNET = 0x8001;

  private final CountingRootRegistry counting = new CountingRootRegistry(true);

  private static byte[] digest() {
    byte[] digest = new byte[64];
    digest[0] = 1;
    return digest;
  }

  private static UpdateStatement statement(int profile) {
    return new UpdateStatement(Artifact.NODE_JAR, profile, 42, digest());
  }

  private static PolicySigning.RootKeys keys(TestRoots.TestRoot root) {
    return new PolicySigning.RootKeys(
        root.profileId(),
        root.privateKeys().values().stream().map(k -> k.bytes()).toList(),
        root.encodedPublicKeys());
  }

  private UpdateVerifier verifier(TestRoots.TestRoot root) throws InvalidKeyException {
    RootProfile profile =
        RootProfile.of(counting.registry, root.profileId(), root.encodedPublicKeys());
    return UpdateVerifier.of(counting.registry, new TrustedRoot(profile, 1, new byte[1]));
  }

  private byte[] sign(TestRoots.TestRoot root) {
    return UpdateSigning.sign(counting.registry, keys(root), statement(root.profileId()));
  }

  @Test
  void theMessageIsArtifactProfileTimestampAndDigest() {
    byte[] message =
        new UpdateStatement(Artifact.APK, 0x8001, 0x0102030405060708L, digest()).message();

    assertThat(message).hasSize(75);
    assertThat(Arrays.copyOf(message, 11)).containsExactly(2, 0x80, 0x01, 1, 2, 3, 4, 5, 6, 7, 8);
    assertThat(Arrays.copyOfRange(message, 11, 75)).isEqualTo(digest());
  }

  @Test
  void theStatementKeepsItsOwnDigest() {
    byte[] digest = digest();
    UpdateStatement statement = new UpdateStatement(Artifact.APK, 1, 1, digest);
    digest[0] = 9;
    statement.digest()[0] = 9;

    assertThat(statement.digest()).isEqualTo(digest());
  }

  @Test
  void aStatementRefusesAProfileOrDigestOutOfRange() {
    for (int profile : new int[] {0, -1, 0x10000}) {
      assertThatThrownBy(() -> new UpdateStatement(Artifact.APK, profile, 1, digest()))
          .isInstanceOf(IllegalArgumentException.class);
    }
    assertThatThrownBy(() -> new UpdateStatement(Artifact.APK, 1, 1, new byte[63]))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void onlyTheTwoArtifactBytesNameAnArtifact() {
    assertThat(Artifact.of(1)).contains(Artifact.NODE_JAR);
    assertThat(Artifact.of(2)).contains(Artifact.APK);
    for (int code : new int[] {0, 3, -1, 0x101}) {
      assertThat(Artifact.of(code)).isEmpty();
    }
  }

  @Test
  void theDigestOfAFileIsSha512() throws Exception {
    byte[] file = {1, 2, 3};

    assertThat(verifier(TestRoots.TESTNET).digest(file))
        .isEqualTo(java.security.MessageDigest.getInstance("SHA-512").digest(file));
  }

  @Test
  void eachSignatureIsCheckedOnce() throws Exception {
    byte[] block = sign(TestRoots.TESTNET);
    counting.verified.clear();

    assertThat(verifier(TestRoots.TESTNET).verify(statement(TESTNET), block)).isTrue();
    assertThat(counting.verified).hasSize(2).doesNotHaveDuplicates();
  }

  @Test
  void theSignatureOfAnotherRootIsRejectedEvenUnderTheSameProfileId() throws Exception {
    byte[] block = sign(TestRoots.TESTNET);
    TestRoots.TestRoot other = TestRoots.PRODUCTION;
    UpdateStatement statement = statement(other.profileId());

    assertThat(verifier(other).rootProfile()).isEqualTo(1);
    assertThat(verifier(other).verify(statement, block)).isFalse();
    assertThat(verifier(other).verify(statement(TESTNET), block)).isFalse();
    assertThat(verifier(other).verify(statement, sign(other))).isTrue();
  }

  @Test
  void brokenInputIsRejectedWithoutAnException() throws Exception {
    UpdateVerifier verifier = verifier(TestRoots.TESTNET);
    byte[] block = sign(TestRoots.TESTNET);

    assertThat(verifier.verify(null, block)).isFalse();
    assertThat(verifier.verify(statement(TESTNET), null)).isFalse();
    for (byte[] broken :
        List.of(
            new byte[0],
            new byte[] {(byte) 0xFF, (byte) 0xFF, (byte) 0xFF},
            new byte[] {0x0a, 0x00},
            SignatureBlock.newBuilder()
                .addSigs(Signature.newBuilder().setAlgId(-1).setSig(ByteString.EMPTY))
                .build()
                .toByteArray())) {
      assertThat(verifier.verify(statement(TESTNET), broken)).isFalse();
    }
  }

  @Test
  void onlyTheCanonicalEncodingOfABlockIsAccepted() throws Exception {
    UpdateVerifier verifier = verifier(TestRoots.TESTNET);
    byte[] block = sign(TestRoots.TESTNET);
    SignatureBlock parsed = SignatureBlock.parseFrom(block);
    UnknownFieldSet unknown =
        UnknownFieldSet.newBuilder()
            .addField(15, UnknownFieldSet.Field.newBuilder().addVarint(1).build())
            .build();
    byte[] outside = parsed.toBuilder().setUnknownFields(unknown).build().toByteArray();
    byte[] inside =
        parsed.toBuilder()
            .setSigs(0, parsed.getSigs(0).toBuilder().setUnknownFields(unknown))
            .build()
            .toByteArray();
    counting.verified.clear();

    assertThat(verifier.verify(statement(TESTNET), outside)).isFalse();
    assertThat(verifier.verify(statement(TESTNET), inside)).isFalse();
    assertThat(counting.verified).isEmpty();
    assertThat(verifier.verify(statement(TESTNET), block)).isTrue();
  }

  @Test
  void aFileIsSignedAsTheStatementOfItsDigestUnderTheProfileOfTheKeys() throws Exception {
    byte[] file = {1, 2, 3};

    UpdateSigning.Signed signed =
        UpdateSigning.sign(counting.registry, Artifact.APK, 42, file, keys(TestRoots.TESTNET));

    UpdateVerifier verifier = verifier(TestRoots.TESTNET);
    assertThat(signed.statement().artifact()).isEqualTo(Artifact.APK);
    assertThat(signed.statement().rootProfile()).isEqualTo(TESTNET);
    assertThat(signed.statement().timestamp()).isEqualTo(42);
    assertThat(signed.statement().digest()).isEqualTo(verifier.digest(file));
    assertThat(verifier.verify(signed.statement(), signed.signatureBlock())).isTrue();
  }

  @Test
  void theSameFileSignedUnderAnotherProfileIsRejectedEvenWithTheSameKeys() throws Exception {
    byte[] file = {1, 2, 3};
    int other = TestRoots.PRODUCTION.profileId();
    PolicySigning.RootKeys sameKeys =
        new PolicySigning.RootKeys(
            other, keys(TestRoots.TESTNET).privateKeys(), TestRoots.TESTNET.encodedPublicKeys());
    UpdateSigning.Signed signed =
        UpdateSigning.sign(counting.registry, Artifact.NODE_JAR, 42, file, sameKeys);
    RootProfile underOther =
        RootProfile.of(counting.registry, other, TestRoots.TESTNET.encodedPublicKeys());
    UpdateVerifier otherVerifier =
        UpdateVerifier.of(counting.registry, new TrustedRoot(underOther, 1, new byte[1]));
    UpdateVerifier verifier = verifier(TestRoots.TESTNET);
    UpdateStatement relabeled =
        new UpdateStatement(Artifact.NODE_JAR, TESTNET, 42, signed.statement().digest());

    assertThat(otherVerifier.verify(signed.statement(), signed.signatureBlock())).isTrue();
    assertThat(verifier.verify(signed.statement(), signed.signatureBlock())).isFalse();
    assertThat(verifier.verify(relabeled, signed.signatureBlock())).isFalse();
  }

  @Test
  void anEmptyOrTooLargeFileIsRefusedBeforeTheKeysAreUsed() {
    PolicySigning.RootKeys unusable = new PolicySigning.RootKeys(TESTNET, List.of(), List.of());
    int max = UpdateStatement.MAX_FILE_BYTES;

    assertThat(max).isEqualTo(39 * 1024 * 1024);
    for (int length : new int[] {0, max + 1}) {
      assertThatThrownBy(
              () ->
                  UpdateSigning.sign(
                      counting.registry, Artifact.NODE_JAR, 42, new byte[length], unusable))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("of " + length + " bytes")
          .hasMessageContaining("1 to " + max + " bytes");
    }
  }

  @Test
  void theFileLengthLimitsAreInclusive() {
    UpdateStatement.checkFileLength(1);
    UpdateStatement.checkFileLength(UpdateStatement.MAX_FILE_BYTES);
    for (long length : new long[] {-1, 0, UpdateStatement.MAX_FILE_BYTES + 1L, 1L << 32}) {
      assertThatThrownBy(() -> UpdateStatement.checkFileLength(length))
          .isInstanceOf(IllegalArgumentException.class);
    }
  }

  @Test
  void theSignerRefusesAStatementOfAnotherProfile() {
    assertThatThrownBy(
            () -> UpdateSigning.sign(counting.registry, keys(TestRoots.TESTNET), statement(1)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("root profile 1");
  }

  @Test
  void theSignerRefusesKeysThatDoNotBelongTogetherAndKeepsThemOutOfTheMessage() {
    PolicySigning.RootKeys mixed =
        new PolicySigning.RootKeys(
            TESTNET,
            keys(TestRoots.TESTNET).privateKeys(),
            TestRoots.PRODUCTION.encodedPublicKeys());

    assertThatThrownBy(
            () -> UpdateSigning.sign(Protocol24Suites.registry(), mixed, statement(TESTNET)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("the public keys of the key file do not belong to its private keys")
        .hasNoCause();
  }

  @Test
  void theSignerHandsOutNothingThatDoesNotVerify() {
    counting.wrongSignatures = true;

    assertThatThrownBy(() -> sign(TestRoots.TESTNET))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("do not verify");
  }

  @Test
  void theSignerChecksEverySignatureItMade() {
    counting.wrongSignaturesOf = AlgId.of(0x0210);

    assertThatThrownBy(() -> sign(TestRoots.TESTNET))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("do not verify");
  }

  @Test
  void aFailureWhileSigningKeepsTheMessageAndCauseOfTheLibraryToItself() {
    counting.signFailure = new IllegalStateException("quotes a private key");

    assertThatThrownBy(() -> sign(TestRoots.TESTNET))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("a private key was refused while signing")
        .hasNoCause();
  }

  @Test
  void theSignedBlockCannotBeChangedFromOutside() {
    byte[] block = {1, 2};
    UpdateSigning.Signed signed = new UpdateSigning.Signed(statement(TESTNET), block);
    block[0] = 9;
    signed.signatureBlock()[1] = 9;

    assertThat(signed.signatureBlock()).containsExactly(1, 2);
  }
}
