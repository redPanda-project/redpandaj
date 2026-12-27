package im.redpanda.crypto;

import java.security.GeneralSecurityException;
import java.security.InvalidKeyException;

/**
 * Port for a key encapsulation mechanism.
 *
 * <p>The ML-KEM-1024 and RP-MLKEM1024-X25519 adapters implement this port; protocol 23 still runs
 * raw X25519 through {@link DiffieHellman}. Every implementation (ML-KEM, DHKEM, hybrid) must pass
 * the same contract test.
 *
 * <p>Implementations are stateless and safe for concurrent use.
 */
public interface Kem {

  /** The algorithm this port implements; every key handle it produces or accepts carries it. */
  AlgId algId();

  /** Length of an encoded public key in bytes. */
  int publicKeyLength();

  /** Length of an encoded private key in bytes. */
  int privateKeyLength();

  /** Length of the seed {@link #deriveKeyPair} expects, in bytes. */
  int seedLength();

  /** Length of the ciphertext {@link #encapsulate} produces, in bytes. */
  int ciphertextLength();

  /** Length of the shared secret in bytes. */
  int sharedSecretLength();

  /** A fresh random key pair. Ephemeral KEM keys are never cached or reused. */
  KeyPair generateKeyPair();

  /**
   * Deterministically derives a key pair from a seed. Seed and label semantics are those of {@link
   * DiffieHellman#deriveKeyPair}.
   *
   * @throws IllegalArgumentException if the seed has the wrong length or the label is not supported
   */
  KeyPair deriveKeyPair(byte[] seed, byte[] label);

  /**
   * Wraps a received public key encoding into a handle of this algorithm.
   *
   * @throws InvalidKeyException if the bytes are not a public key encoding of this algorithm
   */
  PublicKey publicKey(byte[] encoded) throws InvalidKeyException;

  /**
   * Creates a fresh shared secret and the ciphertext that transports it to the holder of the
   * private key.
   *
   * @throws InvalidKeyException if the handle belongs to another algorithm, is malformed or
   *     degenerate
   */
  Encapsulation encapsulate(PublicKey publicKey) throws InvalidKeyException;

  /**
   * Recovers the shared secret from a ciphertext.
   *
   * <p>A ciphertext that was modified or made for another key must never yield the sender's shared
   * secret: the implementation either throws or (implicit rejection) returns an unrelated secret.
   *
   * @throws InvalidKeyException if the handle belongs to another algorithm or is malformed
   * @throws GeneralSecurityException if the ciphertext has the wrong length or is rejected
   */
  byte[] decapsulate(PrivateKey privateKey, byte[] ciphertext) throws GeneralSecurityException;
}
