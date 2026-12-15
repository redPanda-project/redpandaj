package im.redpanda.identity;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.crypto.DiffieHellman;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.suite.Protocol23Suites;
import java.util.Arrays;
import org.junit.jupiter.api.Test;

/**
 * The handle accessors for the X25519 identity encryption key (T189 step 03) and the deprecated
 * BouncyCastle bridges that stay until step 07.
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

  @Test
  @SuppressWarnings("deprecation") // the bridges are the subject of this test
  void deprecatedBridges_exposeTheSameKeysAsBouncyCastleObjects() {
    NodeId full = NodeId.generateWithSimpleKey();
    NodeId publicOnly = NodeId.importPublic(full.exportPublic());
    NodeId idOnly = new NodeId(full.getKademliaId());

    assertThat(full.getEncryptionPubKey().getEncoded())
        .isEqualTo(full.getEncryptionPublicKeyBytes());
    assertThat(full.getEncryptionKey().getEncoded()).isEqualTo(full.encryptionPrivateKey().bytes());
    assertThat(full.getEncryptionKey().generatePublicKey().getEncoded())
        .isEqualTo(full.getEncryptionPublicKeyBytes());
    assertThat(publicOnly.getEncryptionPubKey().getEncoded())
        .isEqualTo(full.getEncryptionPublicKeyBytes());
    assertThat(publicOnly.getEncryptionKey()).isNull();
    assertThat(idOnly.getEncryptionPubKey()).isNull();
    assertThat(idOnly.getEncryptionKey()).isNull();
  }
}
