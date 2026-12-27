package im.redpanda.transport.v24;

import static im.redpanda.transport.v24.CommandV24.Direction.FROM_CLIENT;
import static im.redpanda.transport.v24.CommandV24.Direction.NODE;
import static im.redpanda.transport.v24.CommandV24.Direction.TO_CLIENT;
import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.Command;
import im.redpanda.transport.v24.CommandV24.Direction;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class CommandV24Test {

  /** Every row of the table: type, byte, largest length, who may send it. */
  @ParameterizedTest
  @CsvSource({
    "PING, 5, 64, N C> >C",
    "PONG, 6, 64, N C> >C",
    "REQUEST_PEERLIST, 7, 64, N C>",
    "SEND_PEERLIST, 8, 65536, N >C",
    "UPDATE_V2_OFFER, 17, 65536, N",
    "UPDATE_V2_REQUEST, 18, 64, N",
    "UPDATE_V2_ANSWER, 19, 65536, N",
    "KEY_BUNDLE_REQUEST, 40, 1024, N C>",
    "KEY_BUNDLE_ANSWER, 41, 65536, N >C",
    "POLICY_ANNOUNCE, 42, 64, N C> >C",
    "POLICY_REQUEST, 43, 64, N C> >C",
    "POLICY_ANSWER, 44, 49152, N C> >C",
    "KADEMLIA_STORE, 120, 65536, N",
    "KADEMLIA_GET, 121, 1024, N",
    "KADEMLIA_GET_ANSWER, 122, 65536, N",
    "JOB_ACK, 130, 1024, N",
    "FLASCHENPOST_PUT, 141, 73728, N C>",
    "FLASCHENPOST_V2, 142, 32768, N C>",
    "OUTBOUND_REGISTER_OH_REQ, 150, 16384, C>",
    "OUTBOUND_REGISTER_OH_RES, 151, 1024, >C",
    "OUTBOUND_FETCH_REQ, 152, 16384, C>",
    "OUTBOUND_FETCH_RES, 153, 262144, >C",
    "OUTBOUND_REVOKE_OH_REQ, 154, 16384, C>",
    "OUTBOUND_REVOKE_OH_RES, 155, 1024, >C",
    "OUTBOUND_ACK_FETCH_REQ, 156, 16384, C>",
    "OUTBOUND_ACK_FETCH_RES, 157, 1024, >C",
    "FLASCHENPOST_PUT_RES, 158, 1024, >C",
    "OUTBOUND_SUBSCRIBE_REQ, 159, 16384, C>",
    "OUTBOUND_SUBSCRIBE_RES, 160, 1024, >C",
    "OUTBOUND_NOTIFY, 161, 1024, >C"
  })
  void row(CommandV24 command, int type, int limit, String from) throws Exception {
    byte wire = (byte) type;
    assertThat(command.type()).isEqualTo(wire);
    assertThat(CommandV24.of(wire)).contains(command);
    assertThat(command.maxLength()).isEqualTo(limit);
    assertThat(FrameTypeV24.maxLength(wire)).isEqualTo(limit);
    for (Direction direction : Direction.values()) {
      String symbol = direction == NODE ? "N" : direction == FROM_CLIENT ? "C>" : ">C";
      boolean allowed = from.matches("(.* )?" + symbol + "( .*)?");
      assertThat(command.allows(direction)).as(symbol).isEqualTo(allowed);
      assertThat(CommandV24.maxLength(wire, direction))
          .as(symbol)
          .isEqualTo(allowed ? limit : Math.min(limit, CommandV24.UNKNOWN_MAX_LENGTH));
    }

    // the frame reader takes exactly the limit
    assertThat(read(wire, limit)).isEmpty();
    assertThat(read(wire, limit + 1)).isEqualTo("FRAME_TOO_LONG");
  }

  @Test
  void aTypeWithoutARowGetsTheDefaultLimitFromEveryDirection() {
    for (int type : new int[] {0, 1, 16, 0x2D, 0x6B, 255}) {
      assertThat(CommandV24.of((byte) type)).isEmpty();
      for (Direction direction : new Direction[] {NODE, FROM_CLIENT, TO_CLIENT}) {
        assertThat(CommandV24.maxLength((byte) type, direction)).isEqualTo(65536);
      }
    }
  }

  @Test
  void everyCommandHasARowOrIsNotOnProtocol24() throws IllegalAccessException {
    Map<String, Integer> commands = bytes(Command.class);
    Map<String, Integer> rows = new LinkedHashMap<>();
    for (CommandV24 command : CommandV24.values()) {
      rows.put(command.name(), Byte.toUnsignedInt(command.type()));
    }

    assertThat(rows.values()).doesNotHaveDuplicates();
    assertThat(CommandV24.NOT_ON_PROTOCOL_24).doesNotContainAnyElementsOf(rows.values());
    commands.forEach(
        (name, value) -> {
          if (!CommandV24.NOT_ON_PROTOCOL_24.contains(value)) {
            assertThat(rows).containsEntry(name, value);
          }
        });
    assertThat(commands.values()).containsAll(CommandV24.NOT_ON_PROTOCOL_24);
    // what is no command is a type of protocol 24 only
    Map<String, Integer> frameTypes = bytes(FrameTypeV24.class);
    rows.forEach(
        (name, value) -> {
          if (!commands.containsKey(name)) {
            assertThat(frameTypes).containsEntry(name, value);
            assertThat(commands.values()).doesNotContain(value);
          }
        });
    // and every frame type is either a handshake message or has its row
    frameTypes.forEach(
        (name, value) -> {
          if (!FrameTypeV24.isHandshake(value.byteValue())) {
            assertThat(rows).containsEntry(name, value);
          }
        });
  }

  @Test
  void theNeverAssignedTypeStaysUnknown() throws IllegalAccessException {
    int never = CommandV24.NEVER_ASSIGNED;

    assertThat(never).isEqualTo(0xFE);
    assertThat(CommandV24.of((byte) never)).isEmpty();
    assertThat(bytes(Command.class).values()).doesNotContain(never);
    assertThat(bytes(FrameTypeV24.class).values()).doesNotContain(never);
  }

  /** The failure of the reader for a header of this length, or the empty string. */
  private static String read(byte type, int length) {
    FrameReaderV24 reader = new FrameReaderV24();
    try {
      reader.feed(ByteBuffer.allocate(5).put(type).putInt(length).array());
      reader.next(t -> true, 0);
      return "";
    } catch (HandshakeRejectedV24 e) {
      return e.failure().name();
    }
  }

  private static Map<String, Integer> bytes(Class<?> owner) throws IllegalAccessException {
    Map<String, Integer> values = new LinkedHashMap<>();
    for (Field field : owner.getDeclaredFields()) {
      if (field.getType() == byte.class && !field.isSynthetic()) {
        values.put(field.getName(), Byte.toUnsignedInt(field.getByte(null)));
      }
    }
    return values;
  }
}
