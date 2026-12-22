package im.redpanda.crypto.suite;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.Encapsulation;
import im.redpanda.crypto.Kem;
import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.PublicKey;

/**
 * Test-only KEM for the registry rendering of a LINK row over a KEM: an id of the test range and
 * five distinct lengths, nothing else. It performs no key agreement; every operation throws.
 */
final class FakeKem implements Kem {

  static final AlgId ALG_ID = AlgId.of(0xFF82);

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
    throw new UnsupportedOperationException("FakeKem has lengths only");
  }

  @Override
  public KeyPair deriveKeyPair(byte[] seed, byte[] label) {
    throw new UnsupportedOperationException("FakeKem has lengths only");
  }

  @Override
  public PublicKey publicKey(byte[] encoded) {
    throw new UnsupportedOperationException("FakeKem has lengths only");
  }

  @Override
  public Encapsulation encapsulate(PublicKey publicKey) {
    throw new UnsupportedOperationException("FakeKem has lengths only");
  }

  @Override
  public byte[] decapsulate(PrivateKey privateKey, byte[] ciphertext) {
    throw new UnsupportedOperationException("FakeKem has lengths only");
  }
}
