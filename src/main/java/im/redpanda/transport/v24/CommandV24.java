package im.redpanda.transport.v24;

import java.util.List;
import java.util.Optional;

/**
 * The frames after the handshake of protocol 24: type byte, largest {@code length} (counted as on
 * the wire, with the tag) and who may send them to whom. A command keeps its byte of {@code
 * core.Command}; the types from {@code 0x28} to {@code 0x2C} exist on protocol 24 only. The table
 * is rendered into the wire registry.
 *
 * <p>A limit is never narrower than in an earlier release: a receiver closes on a longer frame.
 */
public enum CommandV24 {
  PING(5, 64, Direction.NODE, Direction.FROM_CLIENT, Direction.TO_CLIENT),
  PONG(6, 64, Direction.NODE, Direction.FROM_CLIENT, Direction.TO_CLIENT),
  REQUEST_PEERLIST(7, 64, Direction.NODE, Direction.FROM_CLIENT),
  SEND_PEERLIST(8, 65536, Direction.NODE, Direction.TO_CLIENT),
  UPDATE_V2_OFFER(17, 65536, Direction.NODE),
  UPDATE_V2_REQUEST(18, 64, Direction.NODE),
  UPDATE_V2_ANSWER(19, 65536, Direction.NODE),
  KEY_BUNDLE_REQUEST(40, 1024, Direction.NODE, Direction.FROM_CLIENT),
  KEY_BUNDLE_ANSWER(41, 65536, Direction.NODE, Direction.TO_CLIENT),
  POLICY_ANNOUNCE(42, 64, Direction.NODE, Direction.FROM_CLIENT, Direction.TO_CLIENT),
  POLICY_REQUEST(43, 64, Direction.NODE, Direction.FROM_CLIENT, Direction.TO_CLIENT),
  POLICY_ANSWER(44, 49152, Direction.NODE, Direction.FROM_CLIENT, Direction.TO_CLIENT),
  KADEMLIA_STORE(120, 65536, Direction.NODE),
  KADEMLIA_GET(121, 1024, Direction.NODE),
  KADEMLIA_GET_ANSWER(122, 65536, Direction.NODE),
  JOB_ACK(130, 1024, Direction.NODE),
  FLASCHENPOST_PUT(141, 73728, Direction.NODE, Direction.FROM_CLIENT),
  FLASCHENPOST_V2(142, 32768, Direction.NODE, Direction.FROM_CLIENT),
  OUTBOUND_REGISTER_OH_REQ(150, 16384, Direction.FROM_CLIENT),
  OUTBOUND_REGISTER_OH_RES(151, 1024, Direction.TO_CLIENT),
  OUTBOUND_FETCH_REQ(152, 16384, Direction.FROM_CLIENT),
  OUTBOUND_FETCH_RES(153, 262144, Direction.TO_CLIENT),
  OUTBOUND_REVOKE_OH_REQ(154, 16384, Direction.FROM_CLIENT),
  OUTBOUND_REVOKE_OH_RES(155, 1024, Direction.TO_CLIENT),
  OUTBOUND_ACK_FETCH_REQ(156, 16384, Direction.FROM_CLIENT),
  OUTBOUND_ACK_FETCH_RES(157, 1024, Direction.TO_CLIENT),
  FLASCHENPOST_PUT_RES(158, 1024, Direction.TO_CLIENT),
  OUTBOUND_SUBSCRIBE_REQ(159, 16384, Direction.FROM_CLIENT),
  OUTBOUND_SUBSCRIBE_RES(160, 1024, Direction.TO_CLIENT),
  OUTBOUND_NOTIFY(161, 1024, Direction.TO_CLIENT);

  /** Who sends a frame to whom. */
  public enum Direction {
    /** A node to a node. */
    NODE,
    /** A light client to a node. */
    FROM_CLIENT,
    /** A node to a light client. */
    TO_CLIENT
  }

  /** The largest {@code length} of a type that has no row; such a frame is skipped. */
  public static final int UNKNOWN_MAX_LENGTH = 65536;

  /** A type byte that no release assigns, so it stays unknown to every build. */
  public static final int NEVER_ASSIGNED = 0xFE;

  /** The command bytes of {@code core.Command} that do not exist on protocol 24. */
  public static final List<Integer> NOT_ON_PROTOCOL_24 =
      List.of(1, 2, 3, 9, 10, 11, 12, 13, 14, 15, 16);

  private static final CommandV24[] BY_TYPE = new CommandV24[256];

  static {
    for (CommandV24 command : values()) {
      BY_TYPE[command.type & 0xFF] = command;
    }
  }

  private final byte type;
  private final int maxLength;
  private final List<Direction> directions;

  CommandV24(int type, int maxLength, Direction... directions) {
    this.type = (byte) type;
    this.maxLength = maxLength;
    this.directions = List.of(directions);
  }

  /** The row of a type byte; empty if protocol 24 has none. */
  public static Optional<CommandV24> of(byte type) {
    return Optional.ofNullable(BY_TYPE[type & 0xFF]);
  }

  /** The largest {@code length} of a frame of this type, whoever sends it. */
  public static int maxLength(byte type) {
    CommandV24 command = BY_TYPE[type & 0xFF];
    return command == null ? UNKNOWN_MAX_LENGTH : command.maxLength;
  }

  /**
   * The largest {@code length} of a frame of this type from this direction. A type that may not
   * come from there is skipped like an unknown one, so it gets the smaller of the two limits.
   */
  public static int maxLength(byte type, Direction direction) {
    CommandV24 command = BY_TYPE[type & 0xFF];
    if (command == null || command.allows(direction)) {
      return maxLength(type);
    }
    return Math.min(command.maxLength, UNKNOWN_MAX_LENGTH);
  }

  public byte type() {
    return type;
  }

  public int maxLength() {
    return maxLength;
  }

  /** In the order of {@link Direction}. */
  public List<Direction> directions() {
    return directions;
  }

  public boolean allows(Direction direction) {
    return directions.contains(direction);
  }
}
