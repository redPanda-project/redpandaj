package im.redpanda.crypto.suite;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.Encapsulation;
import im.redpanda.crypto.Kem;
import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.PublicKey;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.InvalidKeyException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.Arrays;

/**
 * Test-only KEM of the fake LINK row over a KEM: an id of the test range and five lengths that no
 * shipped KEM has. <b>Not a KEM in any cryptographic sense</b>: the secret is a hash of the public
 * key and the ciphertext, so anybody who sees both knows it. It only behaves like one towards the
 * {@link Kem} contract.
 */
final class FakeKem implements Kem {

  static final AlgId ALG_ID = AlgId.of(0xFF82);

  private static final SecureRandom RANDOM = new SecureRandom();

  @Override
  public AlgId algId() {
    return ALG_ID;
  }

  @Override
  public int publicKeyLength() {
    return 41;
  }

  @Override
  public int privateKeyLength() {
    return 42;
  }

  @Override
  public int seedLength() {
    return 43;
  }

  @Override
  public int ciphertextLength() {
    return 44;
  }

  @Override
  public int sharedSecretLength() {
    return 45;
  }

  @Override
  public KeyPair generateKeyPair() {
    byte[] seed = new byte[seedLength()];
    RANDOM.nextBytes(seed);
    return deriveKeyPair(seed, new byte[0]);
  }

  @Override
  public KeyPair deriveKeyPair(byte[] seed, byte[] label) {
    if (seed.length != seedLength()) {
      throw new IllegalArgumentException("fake KEM seed must be " + seedLength() + " bytes");
    }
    byte[] privateKey = digest("private", seed, label, privateKeyLength());
    return new KeyPair(
        new PrivateKey(ALG_ID, privateKey), new PublicKey(ALG_ID, publicPart(privateKey)));
  }

  @Override
  public PublicKey publicKey(byte[] encoded) throws InvalidKeyException {
    if (encoded == null || encoded.length != publicKeyLength()) {
      throw new InvalidKeyException("not a fake KEM public key");
    }
    return new PublicKey(ALG_ID, encoded);
  }

  @Override
  public Encapsulation encapsulate(PublicKey publicKey) throws InvalidKeyException {
    if (publicKey == null || !ALG_ID.equals(publicKey.algId())) {
      throw new InvalidKeyException("not a fake KEM public key");
    }
    byte[] recipient = publicKey(publicKey.bytes()).bytes();
    byte[] ciphertext = new byte[ciphertextLength()];
    RANDOM.nextBytes(ciphertext);
    return new Encapsulation(
        ciphertext, digest("secret", recipient, ciphertext, sharedSecretLength()));
  }

  @Override
  public byte[] decapsulate(PrivateKey privateKey, byte[] ciphertext)
      throws GeneralSecurityException {
    if (privateKey == null
        || !ALG_ID.equals(privateKey.algId())
        || privateKey.bytes().length != privateKeyLength()) {
      throw new InvalidKeyException("not a fake KEM private key");
    }
    if (ciphertext.length != ciphertextLength()) {
      throw new GeneralSecurityException("not a fake KEM ciphertext");
    }
    return digest("secret", publicPart(privateKey.bytes()), ciphertext, sharedSecretLength());
  }

  private byte[] publicPart(byte[] privateKey) {
    return digest("public", privateKey, new byte[0], publicKeyLength());
  }

  private static byte[] digest(String domain, byte[] first, byte[] second, int length) {
    try {
      MessageDigest sha = MessageDigest.getInstance("SHA-512");
      sha.update(("fake kem " + domain).getBytes(StandardCharsets.US_ASCII));
      sha.update(first);
      sha.update(second);
      return Arrays.copyOf(sha.digest(), length);
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }
}
