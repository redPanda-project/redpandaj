package im.redpanda.crypto;

import java.security.InvalidKeyException;

/**
 * Port for a raw Diffie-Hellman key agreement. The output of {@link #agree} is not a key: it must
 * go through a {@link Kdf}.
 *
 * <p>Implementations are stateless and safe for concurrent use.
 */
public interface DiffieHellman {

  /** The algorithm this port implements; every key handle it produces or accepts carries it. */
  AlgId algId();

  /** Length of an encoded public key in bytes. */
  int publicKeyLength();

  /** Length of an encoded private key in bytes. */
  int privateKeyLength();

  /** Length of the seed {@link #deriveKeyPair} expects, in bytes. */
  int seedLength();

  /** Length of the shared secret {@link #agree} returns, in bytes. */
  int sharedSecretLength();

  /** A fresh random key pair (ephemeral keys, new identities). */
  KeyPair generateKeyPair();

  /**
   * Deterministically derives a key pair from a seed: the same seed and label give the same key
   * pair on every node and in every implementation of the same {@link #algId()}.
   *
   * <p><b>Label.</b> The label separates several keys derived from one seed. An empty label means
   * "no separation": the seed is expanded exactly as the algorithm itself defines it. How a
   * non-empty label enters the derivation is fixed per algorithm together with the cross-language
   * vectors (SPEC-crypto-agility §8.4); an implementation that has no such definition rejects a
   * non-empty label instead of ignoring it.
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
   * Wraps a received public key encoding into a handle of this algorithm.
   *
   * <p>A successful return means the encoding is well-formed, not that the key is safe to use:
   * {@link #agree} rejects degenerate keys.
   *
   * @throws InvalidKeyException if the bytes are not a public key encoding of this algorithm
   */
  PublicKey publicKey(byte[] encoded) throws InvalidKeyException;

  /**
   * Computes the shared secret ({@link #sharedSecretLength()} bytes).
   *
   * <p>Contributory behaviour is part of the contract: a peer key that would force a shared secret
   * independent of our private key (small-order points and the like) is rejected, so that such a
   * secret never reaches a KDF.
   *
   * @throws InvalidKeyException if a handle belongs to another algorithm or is malformed, or if the
   *     peer's public key is degenerate — the caller must drop the packet / connection
   */
  byte[] agree(PrivateKey privateKey, PublicKey peerPublicKey) throws InvalidKeyException;
}
