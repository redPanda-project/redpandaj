package im.redpanda.ops;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.ServerContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** The process has one jar: what is found out about it is decided once. */
class SettingsFirstNodeTest {

  private final boolean loadUpdates = Settings.loadUpdates;

  @AfterEach
  void reset() {
    Settings.loadUpdates = loadUpdates;
  }

  @Test
  void aFurtherNodeDoesNotDecideAboutTheJar() {
    ServerContext first = ServerContext.buildDefaultServerContext();
    Settings.loadUpdates = true;

    // there is no redpanda.jar here, so a node which decides turns updates off
    Settings.init(new ServerContext(first));
    assertThat(Settings.loadUpdates).isTrue();

    Settings.init(first);
    assertThat(Settings.loadUpdates).isFalse();
  }
}
