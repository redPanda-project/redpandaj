package im.redpanda.golden;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import im.redpanda.identity.KademliaId;
import im.redpanda.identity.NodeId;
import java.io.IOException;
import java.util.Arrays;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;

/**
 * Golden bytes of the node identity: key derivation from a seed, the 64-byte public and 128-byte
 * private export, the {@link KademliaId}, Ed25519 signatures, and key generation under fixed
 * randomness (including the HashCash grind of {@code new NodeId()}).
 *
 * <p>Production API used: {@code NodeId.fromSeed / importWithPrivate / importPublic / exportPublic
 * / exportWithPrivate / getVerifyKeyBytes / getKademliaId / sign / verify / hasPrivate / hasKey /
 * checkValid / generateWithSimpleKey / new NodeId()}, {@code KademliaId.getBytes / new
 * KademliaId()}.
 */
class IdentityGoldenTest {

  private static final GoldenFile GOLDEN = GoldenFile.open("identity");

  private static final byte[] MESSAGE = Fixtures.ascii("redpanda golden message #1");

  @AfterAll
  static void save() throws IOException {
    GOLDEN.save();
  }

  @Test
  void fromSeedDerivesBothKeypairsAndTheKademliaId() {
    for (String name : new String[] {"alice", "bob"}) {
      NodeId nodeId = NodeId.fromSeed(Fixtures.seed(name));

      GOLDEN.bytes(name + ".seed", Fixtures.seed(name));
      GOLDEN.bytes(name + ".public-export", nodeId.exportPublic());
      GOLDEN.bytes(name + ".private-export", nodeId.exportWithPrivate());
      GOLDEN.bytes(name + ".verify-key", nodeId.getVerifyKeyBytes());
      GOLDEN.bytes(name + ".kademlia-id", nodeId.getKademliaId().getBytes());
      GOLDEN.text(name + ".hashcash-valid", Boolean.toString(nodeId.checkValid()));

      // independent derivation: Ed25519 key = seed, X25519 key = SHA-256(seed),
      // KademliaId = first 20 bytes of SHA-256(verify key)
      assertThat(nodeId.exportPublic()).isEqualTo(Fixtures.publicExport(name));
      assertThat(nodeId.exportWithPrivate()).isEqualTo(Fixtures.privateExport(name));
      assertThat(nodeId.getVerifyKeyBytes()).isEqualTo(Fixtures.verifyKey(name));
      assertThat(nodeId.getKademliaId().getBytes()).isEqualTo(Fixtures.kademliaId(name));
      assertThat(nodeId.hasPrivate()).isTrue();
      assertThat(nodeId.hasKey()).isTrue();
    }
  }

  @Test
  void aCheckedInPrivateExportImportsAndExportsUnchanged() {
    byte[] privateExport =
        GOLDEN.input("alice.private-export", () -> Fixtures.privateExport("alice"));

    NodeId imported = NodeId.importWithPrivate(privateExport);

    assertThat(imported.exportWithPrivate()).isEqualTo(privateExport);
    assertThat(imported.exportPublic())
        .isEqualTo(
            Reference.concat(
                Arrays.copyOfRange(privateExport, 32, 64),
                Arrays.copyOfRange(privateExport, 96, 128)));
    assertThat(imported.getKademliaId().getBytes()).isEqualTo(Fixtures.kademliaId("alice"));
    assertThat(imported).isEqualTo(NodeId.fromSeed(Fixtures.seed("alice")));

    NodeId publicOnly = NodeId.importPublic(imported.exportPublic());
    assertThat(publicOnly.hasPrivate()).isFalse();
    assertThat(publicOnly.hasKey()).isTrue();
    assertThat(publicOnly.exportPublic()).isEqualTo(imported.exportPublic());
    assertThat(publicOnly.getKademliaId().getBytes()).isEqualTo(Fixtures.kademliaId("alice"));
    // exportWithPrivate() of a public-only identity throws IllegalStateException —
    // pinned as today's behaviour, not as desired — see TD
    assertThatThrownBy(publicOnly::exportWithPrivate).isInstanceOf(IllegalStateException.class);
  }

  @Test
  void importsRejectWrongLengthsAndPublicKeysThatDoNotBelongToThePrivateOnes() {
    byte[] privateExport = Fixtures.privateExport("alice");

    byte[] wrongVerifyKey = privateExport.clone();
    wrongVerifyKey[32] ^= 0x01;
    byte[] wrongEncryptionPub = privateExport.clone();
    wrongEncryptionPub[127] ^= 0x01;

    assertThatThrownBy(() -> NodeId.importWithPrivate(wrongVerifyKey))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> NodeId.importWithPrivate(wrongEncryptionPub))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> NodeId.importWithPrivate(Arrays.copyOf(privateExport, 127)))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> NodeId.importPublic(Arrays.copyOf(privateExport, 63)))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> NodeId.fromSeed(new byte[31]))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void signIsPureEd25519OverTheRawBytes() {
    NodeId alice = Fixtures.identity("alice");

    byte[] signature = alice.sign(MESSAGE);
    byte[] emptySignature = alice.sign(new byte[0]);

    GOLDEN.bytes("alice.signature.message-1", signature);
    GOLDEN.bytes("alice.signature.empty", emptySignature);
    assertThat(signature)
        .hasSize(64)
        .isEqualTo(Reference.ed25519Sign(Fixtures.seed("alice"), MESSAGE));
    assertThat(emptySignature)
        .isEqualTo(Reference.ed25519Sign(Fixtures.seed("alice"), new byte[0]));
    assertThat(alice.sign(MESSAGE)).as("Ed25519 signatures are deterministic").isEqualTo(signature);
  }

  /** RFC 8032 section 7.1, TEST 1 and TEST 2 — anchors the signature scheme outside this code. */
  @Test
  void signMatchesTheRfc8032TestVectors() {
    NodeId test1 =
        NodeId.fromSeed(
            Fixtures.hex("9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60"));
    assertThat(Fixtures.hex(test1.getVerifyKeyBytes()))
        .isEqualTo("d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a");
    assertThat(Fixtures.hex(test1.sign(new byte[0])))
        .isEqualTo(
            "e5564300c360ac729086e2cc806e828a84877f1eb8e5d974d873e06522490155"
                + "5fb8821590a33bacc61e39701cf9b46bd25bf5f0595bbe24655141438e7a100b");

    NodeId test2 =
        NodeId.fromSeed(
            Fixtures.hex("4ccd089b28ff96da9db6c346ec114e0f5b8a319f35aba624da8cf6ed4fb8a6fb"));
    assertThat(Fixtures.hex(test2.getVerifyKeyBytes()))
        .isEqualTo("3d4017c3e843895a92b70aa74d1b7ebc9c982ccf2ec4968cc0cd55f12af4660c");
    assertThat(Fixtures.hex(test2.sign(new byte[] {0x72})))
        .isEqualTo(
            "92a009a9f0d4cab8720e820b5f642540a2b27b5416503f8fb3762223ebdb69da"
                + "085ac1e43e15996e458f3613d0f11d8c387b2eaeb4302aeeb00d291612bb0c00");
  }

  @Test
  void verifyAcceptsACheckedInSignatureAndRejectsEveryTamperedVariant() {
    byte[] signature =
        GOLDEN.input(
            "alice.signature.message-1",
            () -> Reference.ed25519Sign(Fixtures.seed("alice"), MESSAGE));
    NodeId alicePublic = Fixtures.publicIdentity("alice");
    NodeId bobPublic = Fixtures.publicIdentity("bob");

    assertThat(alicePublic.verify(MESSAGE, signature)).isTrue();
    assertThat(Fixtures.identity("alice").verify(MESSAGE, signature)).isTrue();

    byte[] otherMessage = MESSAGE.clone();
    otherMessage[0] ^= 0x01;
    assertThat(alicePublic.verify(otherMessage, signature)).isFalse();
    for (int position : new int[] {0, 31, 32, 63}) {
      byte[] tampered = signature.clone();
      tampered[position] ^= 0x01;
      assertThat(alicePublic.verify(MESSAGE, tampered)).as("bit flip at %s", position).isFalse();
    }
    assertThat(alicePublic.verify(MESSAGE, Arrays.copyOf(signature, 63))).isFalse();
    assertThat(alicePublic.verify(MESSAGE, Arrays.copyOf(signature, 65))).isFalse();
    assertThat(alicePublic.verify(MESSAGE, null)).isFalse();
    assertThat(bobPublic.verify(MESSAGE, signature)).isFalse();
    assertThatThrownBy(() -> alicePublic.sign(MESSAGE)).isInstanceOf(RuntimeException.class);
  }

  @Test
  void generateWithSimpleKeyDrawsTheEd25519SeedThenTheX25519Key() {
    String seed = "identity/generate-simple";
    NodeId generated;
    long drawn;
    try (GoldenRandom.Session session = GoldenRandom.activate(seed)) {
      generated = NodeId.generateWithSimpleKey();
      drawn = session.bytesDrawn();
    }

    GOLDEN.bytes("generate-simple.private-export", generated.exportWithPrivate());
    GOLDEN.bytes("generate-simple.kademlia-id", generated.getKademliaId().getBytes());
    GOLDEN.number("generate-simple.random-bytes-drawn", drawn);

    byte[] signingSeed = GoldenRandom.streamBytes(seed, 0, 32);
    byte[] encryptionKey = GoldenRandom.streamBytes(seed, 32, 32);
    assertThat(drawn).isEqualTo(64);
    assertThat(generated.getVerifyKeyBytes()).isEqualTo(Reference.ed25519Public(signingSeed));
    assertThat(generated.exportPublic())
        .isEqualTo(
            Reference.concat(
                Reference.ed25519Public(signingSeed), Reference.x25519Public(encryptionKey)));
    assertThat(Arrays.copyOfRange(generated.exportWithPrivate(), 0, 32)).isEqualTo(signingSeed);
    // the exported X25519 private key is whatever the node keeps of the 32 random bytes (the
    // golden value above pins it); it must be the same scalar as the random bytes
    assertThat(Reference.x25519Public(Arrays.copyOfRange(generated.exportWithPrivate(), 64, 96)))
        .isEqualTo(Reference.x25519Public(encryptionKey));
  }

  /**
   * {@code new NodeId()} with the HashCash proof of work switched on (Surefire switches it off for
   * all other tests): under fixed randomness the grind is deterministic — it must take the same
   * number of candidates and end on the same identity.
   */
  @Test
  void theHashCashGrindOfANewIdentityIsDeterministicUnderFixedRandomness() {
    String seed = "identity/generate-hashcash";
    String property = "redpanda.hashcash.skip";
    String before = System.getProperty(property);
    NodeId generated;
    long drawn;
    System.setProperty(property, "false");
    try (GoldenRandom.Session session = GoldenRandom.activate(seed)) {
      generated = new NodeId();
      drawn = session.bytesDrawn();
    } finally {
      if (before == null) {
        System.clearProperty(property);
      } else {
        System.setProperty(property, before);
      }
    }

    GOLDEN.bytes("generate-hashcash.private-export", generated.exportWithPrivate());
    GOLDEN.bytes("generate-hashcash.kademlia-id", generated.getKademliaId().getBytes());
    GOLDEN.number("generate-hashcash.random-bytes-drawn", drawn);

    assertThat(generated.checkValid()).isTrue();
    assertThat(drawn % 64).isZero();
    assertThat(drawn).as("the first candidate did not satisfy the proof of work").isGreaterThan(64);
    // the winning candidate is the last 64 random bytes drawn
    byte[] signingSeed = GoldenRandom.streamBytes(seed, drawn - 64, 32);
    assertThat(generated.getVerifyKeyBytes()).isEqualTo(Reference.ed25519Public(signingSeed));
    byte[] doubleHash = Reference.sha256(Reference.sha256(generated.getVerifyKeyBytes()));
    assertThat(doubleHash[0]).as("8 leading zero bits of SHA256d(verify key)").isZero();
  }

  @Test
  void aRandomKademliaIdIsTwentyRandomBytes() {
    String seed = "identity/random-kademlia-id";
    KademliaId id;
    long drawn;
    try (GoldenRandom.Session session = GoldenRandom.activate(seed)) {
      id = new KademliaId();
      drawn = session.bytesDrawn();
    }
    assertThat(drawn).isEqualTo(20);
    assertThat(id.getBytes()).isEqualTo(GoldenRandom.streamBytes(seed, 0, 20));
    GOLDEN.bytes("random-kademlia-id", id.getBytes());
  }
}
