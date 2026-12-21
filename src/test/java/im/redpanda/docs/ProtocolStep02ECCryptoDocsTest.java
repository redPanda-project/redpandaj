package im.redpanda.docs;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import im.redpanda.crypto.Aead;
import im.redpanda.crypto.AeadAuthenticationException;
import im.redpanda.crypto.suite.Protocol23Suites;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.SecureRandom;
import org.junit.jupiter.api.Test;

class ProtocolStep02ECCryptoDocsTest {

  @Test
  void documentationExistsAndStatesKeypoints() throws Exception {
    Path doc = Path.of("docs/protocol/02-eccrypto-iv-and-format.md");
    String text = Files.readString(doc);
    assertTrue(text.contains("Title: AES-256-GCM Nonce Handling and Ciphertext Format"));
    assertTrue(text.contains("Fresh nonce"));
    assertTrue(text.contains("ciphertext || tag"));
    assertTrue(text.contains("AeadAuthenticationException"));
  }

  @Test
  void gcmRoundTripAndTagFailure() throws Exception {
    Aead aead = Protocol23Suites.onion().aead();
    assertEquals(32, aead.keyLength());
    assertEquals(12, aead.nonceLength());
    assertEquals(16, aead.tagLength());
    SecureRandom random = new SecureRandom();
    byte[] key = new byte[aead.keyLength()];
    byte[] nonce = new byte[aead.nonceLength()];
    random.nextBytes(key);
    random.nextBytes(nonce);
    byte[] plaintext = "hello".getBytes();
    byte[] aad = "aad".getBytes();

    byte[] ciphertext = aead.seal(key, nonce, plaintext, aad);
    assertEquals(plaintext.length + 16, ciphertext.length);
    assertArrayEquals(plaintext, aead.open(key, nonce, ciphertext, aad));

    // a flipped bit in the ciphertext must fail authentication
    ciphertext[0] ^= 0x01;
    assertThrows(AeadAuthenticationException.class, () -> aead.open(key, nonce, ciphertext, aad));
  }
}
