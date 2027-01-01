package im.redpanda.transport;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.TestNodePolicies;
import im.redpanda.crypto.identity.TestSpeakers;
import im.redpanda.crypto.policy.MemoryPolicyStore;
import im.redpanda.crypto.policy.TestPolicies;
import im.redpanda.crypto.policy.TestRoots;
import im.redpanda.transport.LinkTestNodes.Settings24;
import im.redpanda.transport.v24.CommandV24;
import java.util.Arrays;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Every command of protocol 24 that a node receives has a handler, or expressly needs none. */
class CommandHandlersV24Test {

  /** The commands a node receives that have no row in the dispatcher, each with the reason. */
  private static final Map<CommandV24, String> WITHOUT_HANDLER =
      Map.of(
          CommandV24.PING, "the link answers it itself",
          CommandV24.PONG, "the link takes it as a sign of life");

  private final LinkTestNodes nodes = new LinkTestNodes();

  private Set<CommandV24> handled;

  /** A node as it is wired, with a crypto policy: without one some handlers are left out. */
  @BeforeEach
  void setUp() {
    TestSpeakers.Node own = nodes.speakers.node();
    Settings24 settings = new Settings24();
    settings.production =
        context -> {
          context.setSuiteRegistry(nodes.speakers.linkRegistry());
          context.setNodePolicy(
              TestNodePolicies.of(
                  new TestPolicies(TestRoots.TESTNET).service(1, new MemoryPolicyStore())));
          context.setOwnIdentity(own.identity());
        };
    handled = nodes.node(settings).links.commands().handled();
  }

  @AfterEach
  void tearDown() {
    nodes.close();
  }

  private static Set<CommandV24> receivedByANode() {
    return Arrays.stream(CommandV24.values())
        .filter(
            command ->
                command.allows(CommandV24.Direction.NODE)
                    || command.allows(CommandV24.Direction.FROM_CLIENT))
        .collect(Collectors.toSet());
  }

  @Test
  void everyCommandANodeReceivesHasAHandlerOrNeedsNone() {
    assertThat(receivedByANode())
        .filteredOn(command -> !handled.contains(command))
        .as(
            "commands a node may receive and would skip: register a handler (CommandDispatcherV24,"
                + " or the register method of the service in LinksV24.commands()), or add the"
                + " command to WITHOUT_HANDLER with the reason")
        .containsExactlyInAnyOrderElementsOf(WITHOUT_HANDLER.keySet());
  }

  @Test
  void noHandlerAndNoExceptionIsStale() {
    assertThat(receivedByANode())
        .as("a handler for a command that no node receives: remove it or correct CommandV24")
        .containsAll(handled);
    assertThat(handled)
        .as("an entry of WITHOUT_HANDLER that has a handler now: remove it")
        .doesNotContainAnyElementsOf(WITHOUT_HANDLER.keySet());
    assertThat(receivedByANode())
        .as("an entry of WITHOUT_HANDLER that no node receives: remove it")
        .containsAll(WITHOUT_HANDLER.keySet());
  }
}
