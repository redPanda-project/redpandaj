package im.redpanda.identity;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.crypto.DiffieHellman;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.suite.Protocol23Suites;
import java.util.Arrays;
import org.bouncycastle.crypto.params.X25519PrivateKeyParameters;
import org.bouncycastle.crypto.params.X25519PublicKeyParameters;
import org.junit.jupiter.api.Test;

/**
 * The handle accessors for the X25519 identity encryption key (T189 step 03); the BouncyCastle
 * views they replaced are gone since step 07.
 */
class NodeIdKeyHandleTest {

  private final DiffieHellman keyAgreement = Protocol23Suites.onion().keyAgreement();

  @Test
  void handles_carryTheEncryptionKeyBytesOfTheExports() {
    NodeId nodeId = NodeId.generateWithSimpleKey();
    byte[] privateExport = nodeId.exportWithPrivate();

    assertThat(nodeId.encryptionPublicKey().bytes())
        .isEqualTo(Arrays.copyOfRange(privateExport, 96, 128))
        .isEqualTo(Arrays.copyOfRange(nodeId.exportPublic(), 32, 64))
        .isEqualTo(nodeId.getEncryptionPublicKeyBytes());
    assertThat(nodeId.encryptionPrivateKey().bytes())
        .isEqualTo(Arrays.copyOfRange(privateExport, 64, 96));
  }

  @Test
  void handles_belongToTheKeyAgreementOfTheOnionSuite() throws Exception {
    NodeId alice = NodeId.generateWithSimpleKey();
    NodeId bob = NodeId.generateWithSimpleKey();

    assertThat(alice.encryptionPublicKey().algId()).isEqualTo(keyAgreement.algId());
    assertThat(alice.encryptionPrivateKey().algId()).isEqualTo(keyAgreement.algId());
    assertThat(keyAgreement.agree(alice.encryptionPrivateKey(), bob.encryptionPublicKey()))
        .isEqualTo(keyAgreement.agree(bob.encryptionPrivateKey(), alice.encryptionPublicKey()));
  }

  @Test
  void getEncryptionPublicKeyBytes_returnsACopy() {
    NodeId nodeId = NodeId.generateWithSimpleKey();
    byte[] expected = nodeId.getEncryptionPublicKeyBytes();

    nodeId.getEncryptionPublicKeyBytes()[0] ^= 1;
    nodeId.encryptionPublicKey().bytes()[0] ^= 1;

    assertThat(nodeId.getEncryptionPublicKeyBytes()).isEqualTo(expected);
  }

  @Test
  void aPublicImport_hasThePublicHandleOnly() {
    NodeId full = NodeId.generateWithSimpleKey();
    NodeId publicOnly = NodeId.importPublic(full.exportPublic());

    assertThat(publicOnly.encryptionPublicKey()).isEqualTo(full.encryptionPublicKey());
    assertThat(publicOnly.getEncryptionPublicKeyBytes())
        .isEqualTo(full.getEncryptionPublicKeyBytes());
    assertThat(publicOnly.encryptionPrivateKey()).isNull();
  }

  @Test
  void aNodeIdWithoutKeys_hasNoHandlesUntilSetKeys() throws Exception {
    NodeId full = NodeId.generateWithSimpleKey();
    NodeId idOnly = new NodeId(full.getKademliaId());

    assertThat(idOnly.encryptionPublicKey()).isNull();
    assertThat(idOnly.encryptionPrivateKey()).isNull();

    idOnly.setKeys(full);

    PublicKey publicKey = idOnly.encryptionPublicKey();
    PrivateKey privateKey = idOnly.encryptionPrivateKey();
    assertThat(publicKey).isEqualTo(full.encryptionPublicKey());
    assertThat(privateKey).isEqualTo(full.encryptionPrivateKey());
  }

  /**
   * Independent of the ports: the handles hold exactly the encodings BouncyCastle uses for the same
   * keys (what the deleted {@code getEncryptionPubKey()}/{@code getEncryptionKey()} views handed
   * out), and a NodeId without the key has no handle rather than an empty one.
   */
  @Test
  void handles_holdTheSameKeysAsBouncyCastleObjectsBuiltFromTheirBytes() {
    NodeId full = NodeId.generateWithSimpleKey();
    NodeId publicOnly = NodeId.importPublic(full.exportPublic());
    NodeId idOnly = new NodeId(full.getKademliaId());

    X25519PrivateKeyParameters privateKey =
        new X25519PrivateKeyParameters(full.encryptionPrivateKey().bytes(), 0);
    X25519PublicKeyParameters publicKey =
        new X25519PublicKeyParameters(full.encryptionPublicKey().bytes(), 0);

    assertThat(publicKey.getEncoded()).isEqualTo(full.getEncryptionPublicKeyBytes());
    assertThat(privateKey.getEncoded()).isEqualTo(full.encryptionPrivateKey().bytes());
    assertThat(privateKey.generatePublicKey().getEncoded())
        .isEqualTo(full.getEncryptionPublicKeyBytes());
    assertThat(publicOnly.encryptionPublicKey().bytes())
        .isEqualTo(full.getEncryptionPublicKeyBytes());
    assertThat(publicOnly.encryptionPrivateKey()).isNull();
    assertThat(idOnly.encryptionPublicKey()).isNull();
    assertThat(idOnly.encryptionPrivateKey()).isNull();
  }
}
