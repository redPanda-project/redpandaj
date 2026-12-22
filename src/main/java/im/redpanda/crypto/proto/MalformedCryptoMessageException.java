package im.redpanda.crypto.proto;

import java.security.GeneralSecurityException;

/**
 * A crypto message from the other side does not decode: not protobuf, an id that is no unsigned
 * 16-bit value, or a signature block out of order.
 */
public final class MalformedCryptoMessageException extends GeneralSecurityException {

  private static final long serialVersionUID = 1L;

  MalformedCryptoMessageException(String message) {
    super(message);
  }

  MalformedCryptoMessageException(String message, Throwable cause) {
    super(message, cause);
  }
}
