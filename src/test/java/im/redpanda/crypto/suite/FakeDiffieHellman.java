package im.redpanda.crypto.suite;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.DiffieHellman;
import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.PublicKey;
import java.security.InvalidKeyException;
import java.util.Arrays;
import java.util.Objects;

/**
 * Test-only key agreement for the fake suite {@code 0xFF01}: the real key agreement of the standard
 * registry under a test AlgId, with a public key encoding that is one marker byte longer. The
 * different id and length make sure that nothing a suite conformance run does depends on X25519's
 * numbers.
 */
final class FakeDiffieHellman implements DiffieHellman {

  static final AlgId ALG_ID = AlgId.of(0xFF81);

  private static final byte MARKER = (byte) 0xFD;

  private final DiffieHellman real;

  FakeDiffieHellman(DiffieHellman real) {
    this.real = Objects.requireNonNull(real, "real");
  }

  @Override
  public AlgId algId() {
    return ALG_ID;
  }

  @Override
  public int publicKeyLength() {
    return real.publicKeyLength() + 1;
  }

  @Override
  public int privateKeyLength() {
    return real.privateKeyLength();
  }

  @Override
  public int seedLength() {
    return real.seedLength();
  }

  @Override
  public int sharedSecretLength() {
    return real.sharedSecretLength();
  }

  @Override
  public KeyPair generateKeyPair() {
    return retag(real.generateKeyPair());
  }

  @Override
  public KeyPair deriveKeyPair(byte[] seed, byte[] label) {
    return retag(real.deriveKeyPair(seed, label));
  }

  @Override
  public KeyPair keyPairFromPrivate(byte[] encodedPrivateKey) throws InvalidKeyException {
    return retag(real.keyPairFromPrivate(encodedPrivateKey));
  }

  @Override
  public PublicKey publicKey(byte[] encoded) throws InvalidKeyException {
    if (encoded == null || encoded.length != publicKeyLength() || encoded[0] != MARKER) {
      throw new InvalidKeyException("not a fake DH public key");
    }
    return new PublicKey(ALG_ID, encoded);
  }

  @Override
  public byte[] agree(PrivateKey privateKey, PublicKey peerPublicKey) throws InvalidKeyException {
    if (privateKey == null
        || !ALG_ID.equals(privateKey.algId())
        || privateKey.length() != privateKeyLength()) {
      throw new InvalidKeyException("not a fake DH private key");
    }
    if (peerPublicKey == null || !ALG_ID.equals(peerPublicKey.algId())) {
      throw new InvalidKeyException("not a fake DH public key");
    }
    byte[] peer = publicKey(peerPublicKey.bytes()).bytes();
    return real.agree(
        new PrivateKey(real.algId(), privateKey.bytes()),
        real.publicKey(Arrays.copyOfRange(peer, 1, peer.length)));
  }

  private static KeyPair retag(KeyPair realPair) {
    byte[] realPublic = realPair.publicKey().bytes();
    byte[] fakePublic = new byte[realPublic.length + 1];
    fakePublic[0] = MARKER;
    System.arraycopy(realPublic, 0, fakePublic, 1, realPublic.length);
    return new KeyPair(
        new PrivateKey(ALG_ID, realPair.privateKey().bytes()), new PublicKey(ALG_ID, fakePublic));
  }
}
