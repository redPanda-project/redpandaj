package im.redpanda.transport.v24;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.Command;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class FrameTypeV24Test {

  @Test
  void theTypeBytesAreTheOnesOfTheWire() {
    assertThat(
            new byte[] {
              FrameTypeV24.CLIENT_HELLO,
              FrameTypeV24.SERVER_HELLO,
              FrameTypeV24.POLICY_OFFER,
              FrameTypeV24.IDENTITY,
              FrameTypeV24.NEED_BUNDLE,
              FrameTypeV24.VERIFY,
              FrameTypeV24.FINISHED,
              FrameTypeV24.ALERT,
              FrameTypeV24.PING,
              FrameTypeV24.PONG,
              FrameTypeV24.KEY_BUNDLE_REQUEST,
              FrameTypeV24.KEY_BUNDLE_ANSWER,
              FrameTypeV24.POLICY_ANNOUNCE,
              FrameTypeV24.POLICY_REQUEST,
              FrameTypeV24.POLICY_ANSWER
            })
        .containsExactly(
            0x20, 0x21, 0x22, 0x23, 0x24, 0x25, 0x26, 0x27, 5, 6, 0x28, 0x29, 0x2A, 0x2B, 0x2C);
    assertThat(FrameTypeV24.PING).isEqualTo(Command.PING);
    assertThat(FrameTypeV24.PONG).isEqualTo(Command.PONG);
  }

  @Test
  void noTypeIsTheProtocol23HelloByteOrAnotherCommand() throws IllegalAccessException {
    List<Byte> types = byteConstants(FrameTypeV24.class);
    List<Byte> commands = byteConstants(Command.class);
    commands.remove(Byte.valueOf(Command.PING));
    commands.remove(Byte.valueOf(Command.PONG));

    assertThat(types).hasSize(15).doesNotHaveDuplicates().doesNotContain((byte) 'k');
    assertThat(commands).isNotEmpty().doesNotContain((byte) 'k');
    assertThat(types).doesNotContainAnyElementsOf(commands);
  }

  @Test
  void theLimitsAreTheOnesPerType() {
    assertThat(limits(0x23, 0x25)).containsOnly(65_536);
    assertThat(limits(0x22, 0x27)).containsOnly(49_152);
    assertThat(limits(0x20, 0x21, 0x24, 0x26)).containsOnly(4_096);
    assertThat(limits(5, 6)).containsOnly(64);
    assertThat(limits(0, 0x2D, 0x6B, 0xFF)).containsOnly(65_536);
  }

  @Test
  void theHandshakeTypesAre0x20To0x27() {
    for (int type = 0; type < 256; type++) {
      assertThat(FrameTypeV24.isHandshake((byte) type)).isEqualTo(type >= 0x20 && type <= 0x27);
    }
  }

  private static List<Integer> limits(int... types) {
    List<Integer> limits = new ArrayList<>();
    for (int type : types) {
      limits.add(FrameTypeV24.maxLength((byte) type));
    }
    return limits;
  }

  private static List<Byte> byteConstants(Class<?> owner) throws IllegalAccessException {
    List<Byte> values = new ArrayList<>();
    for (Field field : owner.getDeclaredFields()) {
      if (field.getType() == byte.class && !field.isSynthetic()) {
        values.add(field.getByte(null));
      }
    }
    return values;
  }
}
