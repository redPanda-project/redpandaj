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
    assertThat(Settings.nodesToStart(3, true, new String[0])).isEqualTo(1);
    assertThat(Settings.nodesToStart(1, true, new String[0])).isEqualTo(1);
    assertThat(Settings.nodesToStart(3, false, new String[0])).isEqualTo(3);
  }

  @Test
  void severalNodesStayOutOfThePublicNetwork() {
    assertThat(Settings.nodesToStart(3, false, Settings.parseKnownNodes(null))).isEqualTo(1);
    assertThat(Settings.nodesToStart(3, false, Settings.parseKnownNodes("wrong"))).isEqualTo(1);
    assertThat(
            Settings.nodesToStart(3, false, new String[] {"127.0.0.1:59558", "5.75.137.166:59600"}))
        .isEqualTo(1);
    assertThat(Settings.nodesToStart(3, false, Settings.parseKnownNodes("none"))).isEqualTo(3);
    assertThat(Settings.nodesToStart(3, false, new String[] {"127.0.0.1:59558"})).isEqualTo(3);
    assertThat(Settings.nodesToStart(1, false, Settings.parseKnownNodes(null))).isEqualTo(1);
  }
}
