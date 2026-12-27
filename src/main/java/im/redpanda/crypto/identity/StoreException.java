package im.redpanda.crypto.identity;

import java.security.GeneralSecurityException;

/**
 * Stored identity data cannot be read, written or used. Its message names what failed, never key
 * material.
 */
public final class StoreException extends GeneralSecurityException {

  private static final long serialVersionUID = 1L;

  public StoreException(String message) {
    super(message);
  }

  public StoreException(String message, Throwable cause) {
    super(message, cause);
  }
}
