package im.redpanda.transport;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.Command;
import im.redpanda.core.ServerContext;
import im.redpanda.core.UpdateStartup;
import im.redpanda.crypto.policy.TestRoots;
import im.redpanda.crypto.policy.TrustedRoot;
import java.lang.reflect.Field;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Test;

/**
 * The dispatch table with an update verifier: the one of {@link
 * InboundCommandProcessorDispatchTableTest} and commands 17–19, none of them framed.
 */
class InboundCommandProcessorDispatchTableV2Test {

  @SuppressWarnings("unchecked")
  private static <T> T field(InboundCommandProcessor processor, String name) throws Exception {
    Field field = InboundCommandProcessor.class.getDeclaredField(name);
    field.setAccessible(true);
    return (T) field.get(processor);
  }

  @Test
  void theVerifierAddsExactlyTheThreeCommandsOfVersion2() throws Exception {
    ServerContext context = ServerContext.buildDefaultServerContext();
    UpdateStartup.start(
        context, Optional.of(new TrustedRoot(TestRoots.TESTNET.profile(), 1, new byte[1])));
    var without = new InboundCommandProcessor(ServerContext.buildDefaultServerContext());
    var with = new InboundCommandProcessor(context);

    Map<Byte, ?> old = field(without, "commandHandlers");
    Map<Byte, ?> now = field(with, "commandHandlers");
    Set<Byte> expected = new HashSet<>(old.keySet());
    expected.add(Command.UPDATE_V2_OFFER);
    expected.add(Command.UPDATE_V2_REQUEST);
    expected.add(Command.UPDATE_V2_ANSWER);

    assertThat(now.keySet()).containsExactlyInAnyOrderElementsOf(expected);
    Set<Byte> framed = field(with, "framedCommands");
    assertThat(framed).isEqualTo(field(without, "framedCommands"));
  }
}
