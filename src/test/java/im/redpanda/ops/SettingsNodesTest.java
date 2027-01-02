package im.redpanda.ops;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class SettingsNodesTest {

  @Test
  void oneToSixtyFourNodesAndOtherwiseOne() {
    assertThat(Settings.parseNodes("1")).isEqualTo(1);
    assertThat(Settings.parseNodes(" 14 ")).isEqualTo(14);
    assertThat(Settings.parseNodes("64")).isEqualTo(64);
    for (String wrong : new String[] {null, "", " ", "0", "-3", "65", "two", "2.5"}) {
      assertThat(Settings.parseNodes(wrong)).as("%s", wrong).isEqualTo(1);
    }
  }

  @Test
  void aHiddenNodeRunsAlone() {
    assertThat(Settings.nodesToStart(3, true)).isEqualTo(1);
    assertThat(Settings.nodesToStart(1, true)).isEqualTo(1);
    assertThat(Settings.nodesToStart(3, false)).isEqualTo(3);
  }
}
