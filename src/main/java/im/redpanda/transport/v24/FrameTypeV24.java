package im.redpanda.transport.v24;

import im.redpanda.crypto.suite.HandshakeLimits;

/**
 * The type bytes of protocol-24 frames ({@code u8(type) ‖ u32(length) ‖ body}) and the largest
 * {@code length} each type may carry, counted as on the wire (with the tag, if encrypted). Types
 * share one u8 space with the commands of {@code core.Command}. The limits of the types after the
 * handshake are those of {@link CommandV24}.
 *
 * <p>{@code 0x6B}, the first byte of a protocol-23 handshake, and {@link CommandV24#NEVER_ASSIGNED}
 * are never assigned. The handshake types are rendered into the wire registry from here, all others
 * from {@link CommandV24}.
 */
public final class FrameTypeV24 {

  public static final byte CLIENT_HELLO = 0x20;
  public static final byte SERVER_HELLO = 0x21;
  public static final byte POLICY_OFFER = 0x22;
  public static final byte IDENTITY = 0x23;
  public static final byte NEED_BUNDLE = 0x24;
  public static final byte VERIFY = 0x25;
  public static final byte FINISHED = 0x26;
  public static final byte ALERT = 0x27;

  public static final byte PING = 5;
  public static final byte PONG = 6;

  public static final byte KEY_BUNDLE_REQUEST = 0x28;
  public static final byte KEY_BUNDLE_ANSWER = 0x29;
  public static final byte POLICY_ANNOUNCE = 0x2A;
  public static final byte POLICY_REQUEST = 0x2B;
  public static final byte POLICY_ANSWER = 0x2C;

  private FrameTypeV24() {}

  /** Whether the type is one of the handshake messages. */
  public static boolean isHandshake(byte type) {
    return type >= CLIENT_HELLO && type <= ALERT;
  }

  /**
   * The largest {@code length} of a frame of this type. A type this build does not know gets the
   * default limit of frames that are skipped after the handshake; whether a type is acceptable at
   * all is decided by the state of the connection.
   */
  public static int maxLength(byte type) {
    return switch (type) {
      case IDENTITY -> HandshakeLimits.STANDARD.identityMaxBytes();
      case VERIFY -> HandshakeLimits.STANDARD.verifyMaxBytes();
      case POLICY_OFFER -> HandshakeLimits.STANDARD.policyOfferMaxBytes();
      case ALERT -> HandshakeLimits.STANDARD.alertMaxBytes();
      case CLIENT_HELLO, SERVER_HELLO, NEED_BUNDLE, FINISHED ->
          HandshakeLimits.STANDARD.messageMaxBytes();
      default -> CommandV24.maxLength(type);
    };
  }
}
