package im.redpanda.crypto;

import java.security.InvalidKeyException;

/**
 * Port for the signing half of a signature algorithm; the verifying half is {@link Verifier}, so
 * code that only checks signatures never holds a signing capability.
 *
 * <p>Implementations are stateless and safe for concurrent use.
 */
public interface Signer {

  /** The algorithm this port implements; every key handle it produces or accepts carries it. */
  AlgId algId();

  /** Length of an encoded public key in bytes. */
  int publicKeyLength();

  /** Length of an encoded private key in bytes. */
  int privateKeyLength();

  /** Length of the seed {@link #deriveKeyPair} expects, in bytes. */
  int seedLength();

  /** Length of a signature in bytes. */
  int signatureLength();

  /** A fresh random key pair. */
  KeyPair generateKeyPair();

  /**
   * Deterministically derives a key pair from a seed. Seed and label semantics are those of {@link
   * DiffieHellman#deriveKeyPair}: an empty label expands the seed exactly as the algorithm defines
   * it, an unsupported non-empty label is rejected.
   *
   * @param seed exactly {@link #seedLength()} bytes
   * @param label domain separation label, empty for none; never {@code null}
   * @throws IllegalArgumentException if the seed has the wrong length or the label is not supported
   */
  KeyPair deriveKeyPair(byte[] seed, byte[] label);

  /**
   * Rebuilds the key pair of a stored private key (the encoding {@link PrivateKey#bytes()}
   * returns).
   *
   * @throws InvalidKeyException if the bytes are not a private key of this algorithm
   */
  KeyPair keyPairFromPrivate(byte[] encodedPrivateKey) throws InvalidKeyException;

  /**
   * Signs the message as given (no hashing or prefixing by the caller is implied) and returns
   * {@link #signatureLength()} bytes.
   *
   * @throws InvalidKeyException if the handle belongs to another algorithm or is malformed
   */
  byte[] sign(PrivateKey privateKey, byte[] message) throws InvalidKeyException;
}
