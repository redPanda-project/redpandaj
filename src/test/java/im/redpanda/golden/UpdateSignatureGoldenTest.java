package im.redpanda.golden;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.identity.NodeId;
import im.redpanda.updater.Updater;
import java.io.IOException;
import java.nio.ByteBuffer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;

/**
 * Golden bytes of the update signature (jar and android apk use the same envelope): {@code
 * Ed25519([8 timestamp BE][file bytes])} — pure Ed25519 over the raw bytes, no pre-hash — made with
 * the update-signing identity and checked with {@code Updater.getPublicUpdaterKey().verify(...)}.
 *
 * <p><b>Not pinned at handler level, deliberately.</b> {@code JarUpdateHandler / ApkUpdateHandler
 * .handleAnswerContent} verify against the hard-coded key of the core developers (no test can make
 * a signature it accepts), install files, write settings and trigger a process exit; the only way
 * to substitute the key is the package-private {@code Updater.setPublicUpdaterKeyForTests}, which
 * the existing {@code im.redpanda.updater.UpdateHardeningTest} uses for exactly those handler
 * paths. Signing ({@code Updater.insertNewUpdate}) reads a key file and the wall clock. What both
 * sides compute is pinned here instead: the signed byte layout, a signature made by {@code
 * NodeId.sign} with a fixed key, its acceptance/rejection by {@code NodeId.verify}, and the
 * hard-coded public key the node checks against.
 *
 * <p>Production API used: {@code NodeId.importWithPrivate / importPublic / sign / verify /
 * exportPublic / getVerifyKeyBytes}, {@code Updater.getPublicUpdaterKey()}.
 */
class UpdateSignatureGoldenTest {

  private static final GoldenFile GOLDEN = GoldenFile.open("update-signature");

  /** 2026-08-01T00:00:00Z — a release timestamp above the build-time floor. */
  private static final long TIMESTAMP = 1785542400000L;

  private static final byte[] JAR = Fixtures.counting(0x50, 4096);

  @AfterAll
  static void save() throws IOException {
    GOLDEN.save();
  }

  private static byte[] signedBytes(long timestamp, byte[] file) {
    return ByteBuffer.allocate(8 + file.length).putLong(timestamp).put(file).array();
  }

  @Test
  void theUpdateSignatureCoversTimestampAndFileBytes() {
    NodeId signer = Fixtures.identity("update-signer");

    byte[] signature = signer.sign(signedBytes(TIMESTAMP, JAR));

    GOLDEN.bytes("signer.public-export", signer.exportPublic());
    GOLDEN.bytes("signature", signature);
    assertThat(signature)
        .isEqualTo(
            Reference.ed25519Sign(Fixtures.seed("update-signer"), signedBytes(TIMESTAMP, JAR)));
  }

  @Test
  void aCheckedInUpdateSignatureIsAcceptedAndTamperedUpdatesAreRejected() {
    byte[] signature =
        GOLDEN.input(
            "signature",
            () ->
                Reference.ed25519Sign(Fixtures.seed("update-signer"), signedBytes(TIMESTAMP, JAR)));
    NodeId updaterKey = NodeId.importPublic(Fixtures.publicExport("update-signer"));

    assertThat(updaterKey.verify(signedBytes(TIMESTAMP, JAR), signature)).isTrue();

    byte[] otherJar = JAR.clone();
    otherJar[JAR.length - 1] ^= 0x01;
    byte[] otherSignature = signature.clone();
    otherSignature[33] ^= 0x01;
    assertThat(updaterKey.verify(signedBytes(TIMESTAMP, otherJar), signature)).isFalse();
    assertThat(updaterKey.verify(signedBytes(TIMESTAMP + 1, JAR), signature))
        .as("a re-dated update (rollback protection relies on the signed timestamp)")
        .isFalse();
    assertThat(updaterKey.verify(JAR, signature)).as("without the timestamp prefix").isFalse();
    assertThat(updaterKey.verify(signedBytes(TIMESTAMP, JAR), otherSignature)).isFalse();
    assertThat(Fixtures.publicIdentity("alice").verify(signedBytes(TIMESTAMP, JAR), signature))
        .isFalse();
  }

  /** The key every node checks updates against, as decoded from the Base58 constant. */
  @Test
  void theHardCodedUpdaterKeyOfTheCoreDevelopers() {
    NodeId updaterKey = Updater.getPublicUpdaterKey();

    assertThat(updaterKey).isNotNull();
    assertThat(updaterKey.hasPrivate()).isFalse();
    GOLDEN.bytes("core-developers.public-export", updaterKey.exportPublic());
    GOLDEN.bytes("core-developers.kademlia-id", updaterKey.getKademliaId().getBytes());

    // a signature of the fixed test key is not a signature of the core developers
    assertThat(
            updaterKey.verify(
                signedBytes(TIMESTAMP, JAR),
                Reference.ed25519Sign(Fixtures.seed("update-signer"), signedBytes(TIMESTAMP, JAR))))
        .isFalse();
  }
}
