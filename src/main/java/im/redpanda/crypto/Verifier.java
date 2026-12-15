package im.redpanda.crypto;

import java.security.InvalidKeyException;

/**
 * Port for the verifying half of a signature algorithm (see {@link Signer}).
 *
 * <p>Implementations are stateless and safe for concurrent use.
 */
public interface Verifier {

  /** The algorithm this port implements; every key handle it produces or accepts carries it. */
  AlgId algId();

  /** Length of an encoded public key in bytes. */
  int publicKeyLength();

  /** Length of a signature in bytes. */
  int signatureLength();

  /**
   * Wraps a received public key encoding into a handle of this algorithm, checking that it is a
   * valid encoding.
   *
   * @throws InvalidKeyException if the bytes are not a valid public key of this algorithm
   */
  PublicKey publicKey(byte[] encoded) throws InvalidKeyException;

  /**
   * Checks a signature over the message as given.
   *
   * <p>Never throws for bad input: a {@code null} message, a {@code null} or wrong-length
   * signature, a {@code null} key handle, a key handle of another algorithm and a malformed key all
   * yield {@code false}. Callers rely on this and do not catch around the call.
   */
  boolean verify(PublicKey publicKey, byte[] message, byte[] signature);
}
