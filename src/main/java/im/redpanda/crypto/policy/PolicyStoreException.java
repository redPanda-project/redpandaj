package im.redpanda.crypto.policy;

import java.security.GeneralSecurityException;

/** The stored policy cannot be read or written. */
public final class PolicyStoreException extends GeneralSecurityException {

  private static final long serialVersionUID = 1L;

  public PolicyStoreException(String message) {
    super(message);
  }

  public PolicyStoreException(String message, Throwable cause) {
    super(message, cause);
  }
}
