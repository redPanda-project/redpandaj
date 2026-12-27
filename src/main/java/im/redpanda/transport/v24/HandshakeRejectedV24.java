package im.redpanda.transport.v24;

import im.redpanda.crypto.identity.Fingerprint;
import java.security.GeneralSecurityException;

/** Input of the other side that ends the connection, with the {@link HandshakeFailureV24}. */
public final class HandshakeRejectedV24 extends GeneralSecurityException {

  private static final long serialVersionUID = 1L;

  private final HandshakeFailureV24 failure;

  private final transient Fingerprint found;

  HandshakeRejectedV24(HandshakeFailureV24 failure) {
    this(failure, null);
  }

  HandshakeRejectedV24(HandshakeFailureV24 failure, Fingerprint found) {
    super(failure.name());
    this.failure = failure;
    this.found = found;
  }

  public HandshakeFailureV24 failure() {
    return failure;
  }

  /** The identity the other side named, for {@code PIN_MISMATCH}; otherwise null. */
  public Fingerprint found() {
    return found;
  }
}
