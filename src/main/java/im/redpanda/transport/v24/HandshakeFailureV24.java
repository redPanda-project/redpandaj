package im.redpanda.transport.v24;

/** Why a protocol-24 connection is given up. Every one of them closes the connection. */
public enum HandshakeFailureV24 {
  /** A frame of a type the current state does not expect. */
  UNEXPECTED_TYPE,
  /** A frame longer than the limit of its type. */
  FRAME_TOO_LONG,
  /** An encrypted frame shorter than its tag. */
  FRAME_TOO_SHORT,
  /** More frames of an unauthenticated dialer than the node holds. */
  EARLY_FRAMES_TOO_LONG,
  /** Not protobuf. */
  MALFORMED_MESSAGE,
  /** A body where the message has none. */
  BODY_NOT_EMPTY,
  BAD_NONCE,
  /** No suite, or more than a hello may list. */
  BAD_SUITE_LIST,
  /** A suite id that is no unsigned 16-bit value. */
  BAD_SUITE_ID,
  DUPLICATE_SUITE,
  /** {@code share_suite} is not the first offered suite or, after a retry, not the selected one. */
  BAD_SHARE_SUITE,
  /** The selected suite was not offered, has no key share or is not listed by the node. */
  BAD_SELECTED_SUITE,
  BAD_POLICY_EPOCH,
  BAD_LISTEN_PORT,
  BAD_CLIENT_TYPE,
  /** A second retry, or a hello after a retry that does not repeat what the one before it said. */
  BAD_RETRY,
  /** An {@code Alert} with a code this build does not know. */
  BAD_ALERT,
  /** A policy the other side sent that it is to blame for. */
  POLICY_REJECTED,
  /** A KEM public key or ciphertext of the wrong length. */
  KEM_WRONG_LENGTH,
  KEM_INVALID_KEY,
  KEM_DEGENERATE_KEY,
  KEM_DECAPSULATION_REJECTED,
  /** Neither or both fields, the wrong one of the two, or a ref of the wrong form. */
  BAD_IDENTITY,
  /** A ref to an older bundle than the stored one. */
  REF_OUTDATED,
  /** A ref with another identity than the one pinned for the dialled address. */
  PIN_MISMATCH,
  /** No signature, more than a bundle has signing keys, or signatures out of order. */
  BAD_SIGNATURE_BLOCK,
  MAC_MISMATCH,
  /** No suite that both sides accept, or the own policy offers none. */
  NO_COMMON_SUITE,
  /** A frame that does not open, or a record key that can seal or open nothing more. */
  RECORD_FAILED,
  /** A delivered bundle with another fingerprint or {@code seq} than its ref. */
  BUNDLE_MISMATCH,
  /** A bundle that is not valid: its form, proof of work or signatures. */
  BUNDLE_REFUSED,
  /**
   * A bundle that is expired or valid too far ahead, superseded by a known one, of a signature set
   * the own policy does not accept, or with a signature algorithm this build does not know.
   */
  BUNDLE_UNACCEPTABLE,
  /** The transcript signature is not that of every signing key of the bundle, and no other. */
  SIGNATURE_INVALID,
  /** The policy in force at the end of the handshake no longer accepts the suite. */
  SUITE_NOT_ACCEPTED,
  /** An unexpected error on this side, not a rule of the protocol. */
  INTERNAL_ERROR,
  /** The handshake was given up by {@link HandshakeV24#abort} before this call. */
  ABORTED;

  /**
   * Whether the accepting side holds this failure against the source of the connection: all but
   * those an honest other side can run into and those of this side.
   */
  public boolean countsAgainstSource() {
    return switch (this) {
      case NO_COMMON_SUITE,
          SUITE_NOT_ACCEPTED,
          REF_OUTDATED,
          BUNDLE_UNACCEPTABLE,
          INTERNAL_ERROR,
          ABORTED ->
          false;
      default -> true;
    };
  }
}
