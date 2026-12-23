package im.redpanda.transport.v24;

import java.security.GeneralSecurityException;

/** Input of the other side that ends the connection, with the {@link HandshakeFailureV24}. */
public final class HandshakeRejectedV24 extends GeneralSecurityException {

  private static final long serialVersionUID = 1L;

  private final HandshakeFailureV24 failure;

  HandshakeRejectedV24(HandshakeFailureV24 failure) {
    super(failure.name());
    this.failure = failure;
  }

  public HandshakeFailureV24 failure() {
    return failure;
  }
}
