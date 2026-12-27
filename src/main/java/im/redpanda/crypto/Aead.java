package im.redpanda.crypto;

import java.security.GeneralSecurityException;

/**
 * Port for authenticated encryption with associated data.
 *
 * <p>Codecs read {@link #keyLength()}, {@link #nonceLength()} and {@link #tagLength()} from the
 * port instead of hard-coding them. Implementations are stateless and safe for concurrent use.
 */
public interface Aead {

  /** The algorithm this port implements. */
  AlgId algId();

  /** Key length in bytes. */
  int keyLength();

  /** Nonce length in bytes. */
  int nonceLength();

  /**
   * Authentication tag length in bytes; {@link #seal} output is this much longer than its input.
   */
  int tagLength();

  /**
   * Encrypts and authenticates. Returns {@code ciphertext || tag}, i.e. {@code plaintext.length +
   * tagLength()} bytes.
   *
   * <p>The caller is responsible for never using a nonce twice with the same key.
   *
   * @param key exactly {@link #keyLength()} bytes
   * @param nonce exactly {@link #nonceLength()} bytes
   * @param aad associated data that is authenticated but not encrypted; {@code null} and empty are
   *     equivalent
   * @throws java.security.InvalidKeyException if the key has the wrong length
   * @throws java.security.InvalidAlgorithmParameterException if the nonce has the wrong length
   * @throws GeneralSecurityException if the underlying cipher fails otherwise
   */
  byte[] seal(byte[] key, byte[] nonce, byte[] plaintext, byte[] aad)
      throws GeneralSecurityException;

  /**
   * Verifies and decrypts {@code ciphertext || tag} as produced by {@link #seal}.
   *
   * @param key exactly {@link #keyLength()} bytes
   * @param nonce exactly {@link #nonceLength()} bytes
   * @param aad the associated data given to {@link #seal}; {@code null} and empty are equivalent
   * @throws AeadAuthenticationException if the input does not authenticate — nothing of the
   *     plaintext is released
   * @throws java.security.InvalidKeyException if the key has the wrong length
   * @throws java.security.InvalidAlgorithmParameterException if the nonce has the wrong length
   * @throws GeneralSecurityException if the underlying cipher fails otherwise
   */
  byte[] open(byte[] key, byte[] nonce, byte[] ciphertextAndTag, byte[] aad)
      throws GeneralSecurityException;
}
