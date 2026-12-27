package im.redpanda.transport.v24;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import im.redpanda.crypto.SuiteId;
import im.redpanda.crypto.identity.TestSpeakers;
import im.redpanda.transport.v24.CommandV24.Direction;
import im.redpanda.transport.v24.Handshakes.Party;
import im.redpanda.transport.v24.Handshakes.Wire;
import java.nio.ByteBuffer;
import java.security.GeneralSecurityException;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/** The limits and directions of the command table on an established link, for every sender. */
class CommandLimitsV24Test {

  private static final SuiteId L_H1 = SuiteId.of(0x0111);
  private static final TestSpeakers SPEAKERS = new TestSpeakers();

  private static Wire nodes;
  private static Wire lightClient;

  @BeforeAll
  static void connect() {
    TestSpeakers.Node bob = SPEAKERS.node();
    nodes =
        Wire.of(
                new Party(SPEAKERS, SPEAKERS.node().speaker(), L_H1),
                new Party(SPEAKERS, bob.speaker(), L_H1))
            .run();
    lightClient =
        Wire.light(new Party(SPEAKERS, null, L_H1), new Party(SPEAKERS, bob.speaker(), L_H1)).run();
  }

  /** The side that receives from a sender of this direction. */
  private static EstablishedV24 receiver(Direction from) {
    return switch (from) {
      case NODE -> nodes.acceptor.link;
      case FROM_CLIENT -> lightClient.acceptor.link;
      case TO_CLIENT -> lightClient.dialer.link;
    };
  }

  private static void header(EstablishedV24 receiver, byte type, int length)
      throws HandshakeRejectedV24 {
    FrameReaderV24 reader = new FrameReaderV24();
    reader.feed(ByteBuffer.allocate(5).put(type).putInt(length).array());
    reader.next(receiver::accepts, receiver.minimumLength(), receiver::maxLength);
  }

  @ParameterizedTest
  @EnumSource(Direction.class)
  void aFrameOneByteAboveItsLimitIsRefusedAtItsHeader(Direction from) throws Exception {
    EstablishedV24 receiver = receiver(from);
    for (CommandV24 command : CommandV24.values()) {
      int limit =
          command.allows(from)
              ? command.maxLength()
              : Math.min(command.maxLength(), CommandV24.UNKNOWN_MAX_LENGTH);

      header(receiver, command.type(), limit);
      assertThatThrownBy(() -> header(receiver, command.type(), limit + 1))
          .as("%s from %s", command, from)
          .hasMessageContaining("FRAME_TOO_LONG");
    }
    header(receiver, (byte) 0xFE, CommandV24.UNKNOWN_MAX_LENGTH);
    assertThatThrownBy(() -> header(receiver, (byte) 0xFE, CommandV24.UNKNOWN_MAX_LENGTH + 1))
        .hasMessageContaining("FRAME_TOO_LONG");
  }

  /** Changes the keys of the shared sessions only by their counters, which both sides move. */
  @ParameterizedTest
  @EnumSource(Direction.class)
  void aCommandIsHandedOutOnlyFromASideThatMaySendIt(Direction from)
      throws GeneralSecurityException {
    EstablishedV24 receiver = receiver(from);
    EstablishedV24 sender =
        switch (from) {
          case NODE -> nodes.dialer.link;
          case FROM_CLIENT -> lightClient.dialer.link;
          case TO_CLIENT -> lightClient.acceptor.link;
        };
    for (CommandV24 command : CommandV24.values()) {
      if (command == CommandV24.PING || command == CommandV24.PONG) {
        continue;
      }
      FrameReaderV24 reader = new FrameReaderV24();
      reader.feed(sender.seal(command.type(), new byte[] {1, 2, 3}));
      EstablishedV24.Received received =
          receiver.receive(
              reader
                  .next(receiver::accepts, receiver.minimumLength(), receiver::maxLength)
                  .orElseThrow());

      if (command.allows(from)) {
        assertThat(received.kind()).as("%s", command).isEqualTo(EstablishedV24.Kind.COMMAND);
        assertThat(received.type()).isEqualTo(command.type());
        assertThat(received.body()).containsExactly(1, 2, 3);
      } else {
        assertThat(received.kind()).as("%s", command).isEqualTo(EstablishedV24.Kind.SKIPPED);
        assertThat(received.body()).isEmpty();
      }
    }
  }
}
