package im.redpanda.crypto.identity;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.Signer;
import java.security.InvalidKeyException;

/** A signer that hands everything to another, for tests that change one method. */
class ForwardingSigner implements Signer {

  private final Signer real;

  ForwardingSigner(Signer real) {
    this.real = real;
  }

  @Override
  public AlgId algId() {
    return real.algId();
  }

  @Override
  public int publicKeyLength() {
    return real.publicKeyLength();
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
  public int signatureLength() {
    return real.signatureLength();
  }

  @Override
  public KeyPair generateKeyPair() {
    return real.generateKeyPair();
  }

  @Override
  public KeyPair deriveKeyPair(byte[] seed, byte[] label) {
    return real.deriveKeyPair(seed, label);
  }

  @Override
  public KeyPair keyPairFromPrivate(byte[] encodedPrivateKey) throws InvalidKeyException {
    return real.keyPairFromPrivate(encodedPrivateKey);
  }

  @Override
  public byte[] sign(PrivateKey privateKey, byte[] message) throws InvalidKeyException {
    return real.sign(privateKey, message);
  }
}
