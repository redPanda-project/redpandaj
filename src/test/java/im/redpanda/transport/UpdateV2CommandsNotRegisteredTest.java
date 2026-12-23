package im.redpanda.transport;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.Command;
import im.redpanda.core.ServerContext;
import java.nio.ByteBuffer;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** The update v2 commands are reserved but not yet handled: receiving one ends the connection. */
class UpdateV2CommandsNotRegisteredTest {

  @ParameterizedTest
  @ValueSource(
      bytes = {Command.UPDATE_V2_OFFER, Command.UPDATE_V2_REQUEST, Command.UPDATE_V2_ANSWER})
  void isAnUnknownCommand(byte command) {
    InboundCommandProcessor processor =
        new InboundCommandProcessor(ServerContext.buildDefaultServerContext());
    Peer peer = new Peer("127.0.0.1", 1234);
    peer.setConnected(true);

    int consumed = processor.parseCommand(command, ByteBuffer.allocate(100), peer);

    assertThat(consumed).isZero();
    assertThat(peer.isConnected()).isFalse();
  }
}
