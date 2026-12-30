package im.redpanda.mailbox;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import im.redpanda.identity.KademliaId;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.Reader;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.util.HexFormat;
import javax.crypto.Cipher;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import org.bouncycastle.crypto.params.Ed25519PrivateKeyParameters;
import org.bouncycastle.crypto.signers.Ed25519Signer;
import org.junit.jupiter.api.Test;

/**
 * The vectors of {@code golden/oh_id_vectors.json}, shared with the light client: derived mailbox
 * id, owner signature and owner proof. Checked against production code and, for the key and the
 * signature, against BouncyCastle directly.
 */
class OhIdVectorsTest {

  private static final HexFormat HEX = HexFormat.of();

  @Test
  void theVectorsMatchTheNode() throws Exception {
    JsonObject file = vectors();
    int count = 0;
    for (JsonElement element : file.getAsJsonArray("vectors")) {
      JsonObject vector = element.getAsJsonObject();
      byte[] seed = hex(vector, "auth_key_seed");
      byte[] publicKey = hex(vector, "oh_auth_public_key");
      Ed25519PrivateKeyParameters privateKey = new Ed25519PrivateKeyParameters(seed, 0);
      assertThat(privateKey.generatePublicKey().getEncoded()).isEqualTo(publicKey);

      OhId ohId = OhId.derivedFrom(publicKey);
      assertThat(ohId.toBytes()).isEqualTo(hex(vector, "oh_id"));

      KademliaId nodeId = new KademliaId(hex(vector, "node_id"));
      long expiresAt = vector.get("expires_at_ms").getAsLong();
      byte[] signingBytes = OwnerProof.signingBytes(ohId, nodeId, expiresAt);
      assertThat(signingBytes).isEqualTo(hex(vector, "owner_signing_bytes"));

      byte[] signature = hex(vector, "owner_signature");
      Ed25519Signer signer = new Ed25519Signer();
      signer.init(true, privateKey);
      signer.update(signingBytes, 0, signingBytes.length);
      assertThat(signer.generateSignature()).isEqualTo(signature);
      assertThat(OutboundAuth.isOwnerSignature(publicKey, ohId, nodeId, expiresAt, signature))
          .isTrue();

      OwnerProof.Content content = new OwnerProof.Content(publicKey, expiresAt, signature);
      assertThat(OwnerProof.key(ohId)).isEqualTo(hex(vector, "proof_key"));
      assertThat(OwnerProof.plaintext(content)).isEqualTo(hex(vector, "proof_plaintext"));
      byte[] nonce = hex(vector, "proof_nonce");
      byte[] proof = hex(vector, "owner_proof");
      assertThat(OutboundAuth.sealOwnerProof(ohId, content, nonce)).isEqualTo(proof);
      assertThat(proof).isEqualTo(concat(nonce, gcm(hex(vector, "proof_key"), nonce, content)));

      OwnerProof.Content opened = OutboundAuth.openOwnerProof(ohId, proof);
      assertThat(opened).isNotNull();
      assertThat(opened.publicKey()).isEqualTo(publicKey);
      assertThat(opened.expiresAtMs()).isEqualTo(expiresAt);
      assertThat(opened.signature()).isEqualTo(signature);
      count++;
    }
    assertThat(count).isEqualTo(3);
  }

  private static byte[] gcm(byte[] key, byte[] nonce, OwnerProof.Content content)
      throws GeneralSecurityException {
    Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
    cipher.init(
        Cipher.ENCRYPT_MODE, new SecretKeySpec(key, "AES"), new GCMParameterSpec(128, nonce));
    return cipher.doFinal(OwnerProof.plaintext(content));
  }

  private static byte[] concat(byte[] first, byte[] second) {
    return ByteBuffer.allocate(first.length + second.length).put(first).put(second).array();
  }

  private static byte[] hex(JsonObject vector, String field) {
    return HEX.parseHex(vector.get(field).getAsString());
  }

  private static JsonObject vectors() throws IOException {
    try (InputStream in = OhIdVectorsTest.class.getResourceAsStream("/golden/oh_id_vectors.json");
        Reader reader = new InputStreamReader(in, StandardCharsets.UTF_8)) {
      return JsonParser.parseReader(reader).getAsJsonObject();
    }
  }
}
