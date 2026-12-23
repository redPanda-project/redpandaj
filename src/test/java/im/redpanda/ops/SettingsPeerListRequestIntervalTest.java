package im.redpanda.ops;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class SettingsPeerListRequestIntervalTest {

  private static final String PROPERTY = "redpanda.peerListRequestIntervalMillis";

  private String previous;

  @BeforeEach
  void rememberProperty() {
    previous = System.getProperty(PROPERTY);
    System.clearProperty(PROPERTY);
  }

  @AfterEach
  void restoreProperty() {
    if (previous == null) {
      System.clearProperty(PROPERTY);
    } else {
      System.setProperty(PROPERTY, previous);
    }
  }

  @Test
  void defaultIsThirtySeconds() {
    assertEquals(30_000L, Settings.readPeerListRequestIntervalMillis());
  }

  @Test
  void readsTheSystemProperty() {
    System.setProperty(PROPERTY, " 2000 ");
    assertEquals(2_000L, Settings.readPeerListRequestIntervalMillis());
  }

  @Test
  void unusableValuesFallBackToTheDefault() {
    for (String value : new String[] {"", "  ", "soon", "1.5", "0", "-1"}) {
      System.setProperty(PROPERTY, value);
      assertEquals(30_000L, Settings.readPeerListRequestIntervalMillis(), "value: " + value);
    }
  }
}
