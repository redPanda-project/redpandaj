package im.redpanda.crypto;

import java.security.GeneralSecurityException;

/**
 * {@link Aead#open} could not authenticate its input: the tag did not verify (wrong key, wrong
 * nonce, wrong associated data, modified ciphertext or tag) or the input is too short to contain a
 * tag. The port-level replacement for {@code javax.crypto.AEADBadTagException}, which protocol code
 * may not reference.
 */
public class AeadAuthenticationException extends GeneralSecurityException {

  private static final long serialVersionUID = 1L;

  public AeadAuthenticationException(String message) {
    super(message);
  }

  public AeadAuthenticationException(String message, Throwable cause) {
    super(message, cause);
  }
}
