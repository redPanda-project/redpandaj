package im.redpanda;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.Server;
import im.redpanda.core.ServerContext;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** The further nodes of a process are started one after the other. */
class SeveralNodesStartTest {

  private final ServerContext first = new ServerContext();
  private final List<ServerContext> startedNodes = new ArrayList<>();

  @AfterEach
  void reset() {
    Server.setShuttingDown(false);
  }

  @Test
  void everyNodeNeedsAPortFromOneTo65535() {
    assertThat(App.portsFit(1, 3)).isTrue();
    assertThat(App.portsFit(65533, 3)).isTrue();
    assertThat(App.portsFit(65534, 3)).isFalse();
    assertThat(App.portsFit(0, 3)).isFalse();
    assertThat(App.portsFit(-5, 3)).isFalse();
    assertThat(App.portsFit(Integer.MAX_VALUE, 3)).isFalse();
  }

  @Test
  void eachFurtherNodeIsOfTheProcessOfTheFirst() {
    App.startFurther(first, 3, startedNodes::add);

    assertThat(startedNodes).extracting(ServerContext::getNumber).containsExactly(1, 2);
    assertThat(startedNodes).allMatch(node -> node.getGroup() == first.getGroup());
  }

  @Test
  void noFurtherNodeIsStartedOnceAShutdownHasBegun() {
    App.startFurther(
        first,
        3,
        node -> {
          startedNodes.add(node);
          Server.setShuttingDown(true);
        });

    assertThat(startedNodes).hasSize(1);
  }
}
