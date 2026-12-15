package im.redpanda.identity;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.gson.Gson;
import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.suite.Protocol23Suites;
import java.util.Arrays;
import java.util.Base64;
import java.util.HexFormat;
import org.junit.jupiter.api.Test;

/**
 * Pins that a plain reflective {@link Gson} (no {@code NodeIdTypeAdapter}) can neither write the
 * private keys of a {@link NodeId} or a {@link PrivateKey} out nor build key handles of a NodeId
 * out of foreign JSON. Persistence goes through {@code NodeIdCodec} / {@code NodeIdTypeAdapter};
 * this test guards the path nobody uses today.
 */
class NodeIdGsonReflectionTest {

  private static final byte[] FOREIGN_KEY = filled((byte) 0x5a);

  @Test
  void defaultGsonWritesNoPrivateKeyMaterialOfANodeId() {
    NodeId nodeId = NodeId.generateWithSimpleKey();
    byte[] export = nodeId.exportWithPrivate();
    byte[] signingKey = Arrays.copyOfRange(export, 0, 32);
    byte[] encryptionKey = Arrays.copyOfRange(export, 64, 96);

    String json = new Gson().toJson(nodeId);

    assertNoKeyMaterial(json, signingKey);
    assertNoKeyMaterial(json, encryptionKey);
  }

  @Test
  void defaultGsonWritesNoKeyMaterialOfAPrivateKeyOrKeyPairHeldElsewhere() {
    NodeId nodeId = NodeId.generateWithSimpleKey();
    PrivateKey key = nodeId.encryptionPrivateKey();
    byte[] keyBytes = key.bytes();

    assertNoKeyMaterial(new Gson().toJson(key), keyBytes);
    assertNoKeyMaterial(
        new Gson().toJson(new KeyPair(key, nodeId.encryptionPublicKey())), keyBytes);
  }

  /**
   * Gson builds a NodeId through its public no-argument constructor, i.e. a freshly generated
   * identity; the key fields of the JSON are ignored, so foreign key bytes never become a handle.
   */
  @Test
  void defaultGsonIgnoresForeignKeysAndYieldsAFreshIdentity() {
    String foreign = foreignKeyJson();
    String json =
        "{\"signingKey\":"
            + foreign
            + ",\"verifyKey\":"
            + foreign
            + ",\"encryptionKey\":"
            + foreign
            + ",\"encryptionPubKey\":"
            + foreign
            + "}";

    NodeId nodeId = new Gson().fromJson(json, NodeId.class);

    byte[] export = nodeId.exportWithPrivate();
    for (int offset = 0; offset < NodeId.PRIVATE_KEYLEN; offset += 32) {
      assertFalse(
          Arrays.equals(FOREIGN_KEY, Arrays.copyOfRange(export, offset, offset + 32)),
          "foreign key bytes at offset " + offset);
    }
    // the fresh identity is self-consistent: what Gson returns is an ordinary generated NodeId
    byte[] message = {1, 2, 3};
    assertTrue(nodeId.verify(message, nodeId.sign(message)));
    assertArrayEquals(export, NodeId.importWithPrivate(export).exportWithPrivate());
  }

  /**
   * The KademliaId is transient too: Gson writes nothing of a NodeId, whether the id was already
   * computed or the NodeId was built from a bare KademliaId, so the output does not depend on when
   * {@link NodeId#getKademliaId()} was first called.
   */
  @Test
  void defaultGsonWritesNoKademliaId() {
    NodeId withKeys = NodeId.generateWithSimpleKey();
    assertEquals("{}", new Gson().toJson(withKeys));
    withKeys.getKademliaId();
    assertEquals("{}", new Gson().toJson(withKeys));
    assertEquals("{}", new Gson().toJson(new NodeId(withKeys.getKademliaId())));
  }

  /**
   * A foreign KademliaId in the JSON is ignored as well: the result is the fresh identity of the
   * no-argument constructor with an id that matches its own keys, so it is not equal to the NodeId
   * the id came from (an object equal to the original whose keys do not match the id would sign as
   * an identity it is not).
   */
  @Test
  void defaultGsonIgnoresAForeignKademliaId() {
    NodeId original = NodeId.generateWithSimpleKey();
    String json = "{\"kademliaId\":" + new Gson().toJson(original.getKademliaId()) + "}";

    NodeId nodeId = new Gson().fromJson(json, NodeId.class);

    assertNotEquals(original, nodeId);
    assertNotEquals(original.getKademliaId(), nodeId.getKademliaId());
    assertTrue(nodeId.hasPrivate());
    assertEquals(
        NodeId.importPublic(nodeId.exportPublic()).getKademliaId(), nodeId.getKademliaId());
    byte[] message = {1, 2, 3};
    assertFalse(original.verify(message, nodeId.sign(message)));
  }

  /** A PrivateKey has no no-argument constructor: Gson yields a handle without key bytes. */
  @Test
  void defaultGsonCannotBuildAPrivateKeyWithForeignBytes() {
    PrivateKey key = new Gson().fromJson(foreignKeyJson(), PrivateKey.class);

    assertNotNull(key);
    assertThrows(NullPointerException.class, key::bytes);
    // such a handle is unusable at the ports too: it fails loudly instead of yielding a secret
    PublicKey peer = NodeId.generateWithSimpleKey().encryptionPublicKey();
    assertThrows(
        NullPointerException.class, () -> Protocol23Suites.onion().keyAgreement().agree(key, peer));
  }

  private static String foreignKeyJson() {
    PrivateKey template = NodeId.generateWithSimpleKey().encryptionPrivateKey();
    String algId = new Gson().toJson(template.algId());
    return "{\"algId\":" + algId + ",\"bytes\":" + Arrays.toString(FOREIGN_KEY) + "}";
  }

  private static void assertNoKeyMaterial(String json, byte[] key) {
    String numberArray = Arrays.toString(key).replace(" ", "");
    String compact = json.replace(" ", "");
    assertFalse(compact.contains(numberArray), "number array in " + json);
    assertFalse(
        compact.contains(numberArray.substring(1, numberArray.length() - 1)),
        "number list in " + json);
    assertFalse(json.contains(Base64.getEncoder().encodeToString(key)), "Base64 in " + json);
    assertFalse(json.contains(Base64.getUrlEncoder().encodeToString(key)), "Base64url in " + json);
    assertFalse(json.toLowerCase().contains(HexFormat.of().formatHex(key)), "hex in " + json);
  }

  private static byte[] filled(byte value) {
    byte[] bytes = new byte[32];
    Arrays.fill(bytes, value);
    return bytes;
  }
}
