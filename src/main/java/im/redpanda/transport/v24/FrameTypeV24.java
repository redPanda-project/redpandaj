package im.redpanda.transport.v24;

/**
 * The type bytes of protocol-24 frames ({@code u8(type) ‖ u32(length) ‖ body}) and the largest
 * {@code length} each type may carry, counted as on the wire (with the tag, if encrypted). Types
 * share one u8 space with the commands of {@code core.Command}.
 *
 * <p>{@code 0x6B}, the first byte of a protocol-23 handshake, is never assigned. Every {@code byte}
 * constant here is rendered into the wire registry, except {@link #PING} and {@link #PONG}, which
 * keep the bytes of their commands.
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

  private static final int IDENTITY_OR_VERIFY_LIMIT = 64 * 1024;
  private static final int POLICY_OR_ALERT_LIMIT = 48 * 1024;
  private static final int HANDSHAKE_LIMIT = 4 * 1024;
  private static final int PING_OR_PONG_LIMIT = 64;
  private static final int UNKNOWN_LIMIT = 64 * 1024;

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
      case IDENTITY, VERIFY -> IDENTITY_OR_VERIFY_LIMIT;
      case POLICY_OFFER, ALERT -> POLICY_OR_ALERT_LIMIT;
      case CLIENT_HELLO, SERVER_HELLO, NEED_BUNDLE, FINISHED -> HANDSHAKE_LIMIT;
      case PING, PONG -> PING_OR_PONG_LIMIT;
      default -> UNKNOWN_LIMIT;
    };
  }
}
